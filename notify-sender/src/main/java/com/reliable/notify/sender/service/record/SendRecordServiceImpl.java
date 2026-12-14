package com.reliable.notify.sender.service.record;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.Channel;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.channel.ChannelHandler;
import com.reliable.notify.sender.channel.ChannelSendException;
import com.reliable.notify.sender.channel.SendMessage;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.sender.service.dedup.DedupTicket;
import com.reliable.notify.sender.service.dedup.FrequencyDeduper;
import com.reliable.notify.sender.service.internal.NotifyApiGateway;
import com.reliable.notify.sender.service.quiet.QuietHours;
import com.reliable.notify.sender.service.ratelimit.ChannelRateLimiter;
import com.reliable.notify.sender.service.template.TemplateRenderer;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
@Slf4j
public class SendRecordServiceImpl implements SendRecordService {

    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordTransitionService transitionService;
    @Resource
    private TemplateRenderer templateRenderer;
    @Resource
    private ChannelErrorClassifier errorClassifier;
    @Resource
    private NotifyApiGateway notifyApiGateway;
    @Resource
    private QuietHours quietHours;
    @Resource
    private FrequencyDeduper frequencyDeduper;
    @Resource
    private ChannelRateLimiter rateLimiter;

    /**
     * 每个渠道一个处理器。用构造器注入：有了新渠道只要加一个 Bean，这里不用改
     */
    private final Map<Channel, ChannelHandler> handlers = new EnumMap<>(Channel.class);

    public SendRecordServiceImpl(List<ChannelHandler> handlerList) {
        for (ChannelHandler handler : handlerList) {
            handlers.put(handler.channel(), handler);
        }
    }

    // ====================================
    // 消费
    // ====================================

    @Override
    public void consume(OutboxPayload payload) {
        // 1. 消息体里带着发送所需的全部数据（渠道、接收人、模板变量、模板内容），不用回表。
        //    旧格式的消息体不带这些，到接入服务去取；取不到的话这条消息只能丢弃
        OutboxPayload message = completePayload(payload);
        if (message == null) {
            return;
        }
        OutboxPayload.Template template = message.template();

        // 2. 确定要处理哪些接收人：普通消息是请求里的全部接收人，补偿消息只针对一条发送记录
        List<String> receivers;
        if (message.isTargeted()) {
            SendRecordDO target = sendRecordMapper.selectById(message.recordId());
            if (target == null || !target.getRequestId().equals(message.requestId())) {
                log.error("[consume][补偿消息指向的发送记录不存在，只能丢弃。recordId: {}]", message.recordId());
                return;
            }
            receivers = List.of(target.getReceiver());
        } else {
            receivers = message.receivers();
        }

        // 3. 逐个接收人处理。只要有一个人是「可重试的失败」，整条消息就抛异常，让 RocketMQ 稍后重新投递。
        //    重新投递时，已经成功的接收人会被状态机跳过，不会重复发送
        boolean needRetry = false;
        for (String receiver : receivers) {
            if (processReceiver(message, template, receiver) == Outcome.RETRY_LATER) {
                needRetry = true;
            }
        }
        if (needRetry) {
            throw new RetryableSendException("有接收人发送失败且可以重试。requestId: " + message.requestId());
        }
    }

    /**
     * 消息体完整就原样返回；不完整（拆分之前提交的旧格式消息，或者内容坏了）就向接入服务取这个请求最初提交时的消息体
     *
     * @return 完整的消息体；请求在接入服务那里已经不存在时返回 null，这条消息只能丢弃
     * @throws RuntimeException 接入服务连不上或超时：异常抛出去让 RocketMQ 稍后重新投递
     */
    private OutboxPayload completePayload(OutboxPayload payload) {
        if (payload.isComplete()) {
            return payload;
        }
        log.info("[consume][消息体不完整，向接入服务取完整的消息体。requestId: {}]", payload.requestId());
        try {
            // 取回来的是「针对这个请求的全部接收人」的消息体，要保留原来针对的那一条记录
            return notifyApiGateway.payloadOf(payload.requestId()).forRecord(payload.recordId());
        } catch (ServiceException ex) {
            if (ex.getCode() == ErrorCode.NOT_FOUND.getCode()) {
                log.error("[consume][找不到通知请求，这条消息只能丢弃。requestId: {}]", payload.requestId());
                return null;
            }
            throw ex;
        } catch (RuntimeException ex) {
            throw NotifyApiGateway.unavailable("取回这条通知的内容", ex);
        }
    }

    /**
     * 处理一个接收人
     *
     * @param message  这条通知的消息体。被推迟时要靠它写一条重新投递的消息
     * @param template 模板在提交那一刻的内容
     */
    private Outcome processReceiver(OutboxPayload message, OutboxPayload.Template template, String receiver) {
        String requestId = message.requestId();
        Channel channel;
        try {
            channel = Channel.valueOf(message.channel());
        } catch (IllegalArgumentException ex) {
            // 数据有问题，重试没有意义
            log.error("[processReceiver][通知请求的渠道无法识别，只能丢弃。requestId: {}，渠道: {}]",
                    requestId, message.channel());
            return Outcome.SKIPPED;
        }

        // 1. 幂等：先试着插入一条 PENDING 记录。(request_id, receiver, channel) 上的唯一索引冲突，
        //    说明这条消息之前投递过，改成查出已有的记录，由下面的状态机决定要不要再发
        SendRecordDO record = insertOrLoadRecord(requestId, channel, receiver);

        // 2. 状态机：只有 PENDING 会被处理。
        //    SUCCESS / FAILED / FILTERED 是终态；DEAD 等人工补偿；
        //    SENDING 说明别的线程正在发，或者上次发到一半崩溃了（由超时任务处理）。这些都直接跳过
        if (!SendRecordStatus.PENDING.name().equals(record.getStatus())) {
            log.info("[processReceiver][记录 {} 的状态是 {}，本次不再发送。requestId: {}，接收人: {}]",
                    record.getId(), record.getStatus(), requestId, receiver);
            return Outcome.SKIPPED;
        }

        // 3. 抢占：PENDING → SENDING，拿到这一次发送的号。抢不到说明别的线程刚好把它抢走了。
        //    之后改这条记录的状态都要带上这个号：发送途中卡住太久、被别的线程重发的话，号会变，过时的结果就写不进去
        Integer attempt = transitionService.markSending(record.getId(), requestId);
        if (attempt == null) {
            return Outcome.SKIPPED;
        }

        // 4. 发送前的三道检查。放在抢占之后，是因为只有抢到 SENDING 的那个线程才有资格下结论：
        //    同一条消息被重复投递时，两个线程处理的是同一条记录，不能各自判断、各自改状态

        // 4.1 夜间屏蔽：非紧急通知在屏蔽时段里不发，退回去等到时段结束再投递
        Optional<LocalDateTime> quietUntil = quietHours.shouldDefer(Boolean.TRUE.equals(template.urgent()));
        if (quietUntil.isPresent()) {
            transitionService.deferUntil(message, record, attempt, quietHours.reason(), quietUntil.get());
            return Outcome.DEFERRED;
        }

        // 4.2 频次去重：给这次发送占一个名额。占不到说明这个接收人最近收到的太多了，不再发
        DedupTicket ticket = frequencyDeduper.reserve(message.templateCode(), template.dedupRule(), receiver, record.getId());
        if (!ticket.allowed()) {
            transitionService.markFiltered(record.getId(), requestId, attempt, ticket.reason());
            return Outcome.FILTERED;
        }

        // 4.3 渠道限流：拿不到令牌。这不算发送失败，不占 RocketMQ 的重试次数，退回去等一会儿再投递。
        //     默认按渠道配额排队，关闭排队时按次数退避
        if (!rateLimiter.tryAcquire(channel)) {
            // 名额先还回去，下一次重新处理时会重新占
            ticket.release();
            int timesDeferred = (record.getDeferCount() != null ? record.getDeferCount() : 0) + 1;
            transitionService.deferForRateLimit(message, record, attempt,
                    "渠道限流（" + rateLimiter.describeRule(channel) + "），没有发送", rateLimiter.nextDeferDelayMs(channel, timesDeferred));
            return Outcome.DEFERRED;
        }

        // 5. 渲染并发送
        try {
            ChannelHandler handler = handlers.get(channel);
            if (handler == null) {
                throw new ChannelSendException(false, "没有「" + channel + "」渠道的处理器");
            }
            Map<String, Object> params = message.params() != null ? message.params() : Map.of();
            // 模板是提交那一刻的快照（在消息体里）。提交之后模板被修改或删除，都不影响已经在路上的这条通知
            String title = templateRenderer.render(template.title(), params);
            String content = templateRenderer.render(template.content(), params);
            // 把最终要发的内容记下来，排查问题时能直接看到发了什么
            sendRecordMapper.updateContent(record.getId(), content);
            handler.send(new SendMessage(record.getId(), requestId, receiver, title, content));
        } catch (Exception ex) {
            if (channel == Channel.EMAIL && ex instanceof org.springframework.mail.MailSendException mail
                    && !connectionRefused(mail)) {
                transitionService.markUnknown(record.getId(), requestId, attempt);
                return Outcome.UNCERTAIN;
            }
            // 6. 失败：先把频次名额还回去（没有发出去，不该占着名额），再给错误分类。
            //    可重试的退回 PENDING 等 RocketMQ 重新投递；不可重试的直接标 FAILED
            ticket.release();
            boolean retryable = errorClassifier.isRetryable(ex);
            transitionService.markFailure(record.getId(), requestId, attempt, retryable, errorClassifier.describe(ex));
            return retryable ? Outcome.RETRY_LATER : Outcome.FAILED;
        }

        // 7. 成功
        transitionService.markSuccess(record.getId(), requestId, attempt);
        return Outcome.SENT;
    }

    /**
     * @return 已有的（或者刚插入的）发送记录
     */
    private SendRecordDO insertOrLoadRecord(String requestId, Channel channel, String receiver) {
        try {
            return transitionService.createPendingRecord(requestId, channel.name(), receiver);
        } catch (DuplicateKeyException ex) {
            // 唯一索引冲突：这条消息之前投递过。查出已有的记录
            SendRecordDO existing = sendRecordMapper.selectOne(Wrappers.lambdaQuery(SendRecordDO.class)
                    .eq(SendRecordDO::getRequestId, requestId)
                    .eq(SendRecordDO::getReceiver, receiver)
                    .eq(SendRecordDO::getChannel, channel.name()));
            if (existing == null) {
                // 理论上走不到这里。真发生了就让 RocketMQ 重新投递，下一次就能查到了
                throw new IllegalStateException("发送记录唯一索引冲突，却查不到已有的记录。requestId: "
                        + requestId + "，接收人: " + receiver, ex);
            }
            return existing;
        }
    }

    // ====================================
    // 死信
    // ====================================

    @Override
    public void markDead(OutboxPayload payload) {
        List<SendRecordDO> records;
        if (payload.recordId() != null) {
            SendRecordDO target = sendRecordMapper.selectById(payload.recordId());
            if (target == null || !payload.requestId().equals(target.getRequestId())) {
                log.error("[markDead] 定向死信找不到匹配记录，requestId={}，recordId={}", payload.requestId(), payload.recordId());
                return;
            }
            records = List.of(target);
        } else {
            records = sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                    .eq(SendRecordDO::getRequestId, payload.requestId()));
        }

        int created = 0;
        if (!payload.isTargeted()) {
            // 旧格式没有接收人，完全没有记录时才依赖 API，避免影响已有记录的死信处理。
            OutboxPayload source = records.isEmpty() && !payload.isComplete() ? completePayload(payload) : payload;
            if (source != null && source.channel() != null && source.receivers() != null) {
                var missing = new LinkedHashSet<>(source.receivers());
                for (SendRecordDO record : records) {
                    if (source.channel().equals(record.getChannel())) {
                        missing.remove(record.getReceiver());
                    }
                }
                for (String receiver : missing) {
                    if (transitionService.createMissingDeadRecord(payload.requestId(), source.channel(), receiver)) {
                        created++;
                    }
                }
            }
        }

        int marked = 0;
        for (SendRecordDO record : records) {
            // 只处理还没到终态的记录。已经 SUCCESS 的不用管；已经 FAILED 的本来就不重试，保持原样
            if (SendRecordStatus.PENDING.name().equals(record.getStatus())
                    || SendRecordStatus.SENDING.name().equals(record.getStatus())) {
                if (transitionService.markDead(record)) {
                    marked++;
                }
            }
        }
        log.warn("[markDead][消息进入死信队列。requestId: {}，已有 {} 条，转为 DEAD {} 条，补建 DEAD {} 条]",
                payload.requestId(), records.size(), marked, created);
    }

    // ====================================
    // 人工补偿
    // ====================================

    @Override
    public SendRecordDO retryDeadRecord(Long recordId) {
        // 1. 校验记录存在
        SendRecordDO record = sendRecordMapper.selectById(recordId);
        if (record == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "发送记录不存在：" + recordId);
        }

        // 2. 取这个请求最初提交时的消息体。它在接入服务那里（通知请求和模板都归接入服务），这里读不到。
        //    单体时是直接查 notify_request，拆分后变成一次服务之间的调用。放在事务之外：接入服务不在线时不去占数据库连接
        OutboxPayload payload;
        try {
            payload = notifyApiGateway.payloadOf(record.getRequestId());
        } catch (ServiceException ex) {
            if (ex.getCode() == ErrorCode.NOT_FOUND.getCode()) {
                throw new ServiceException(ErrorCode.NOT_FOUND, "通知请求不存在，没法补偿：" + record.getRequestId());
            }
            throw ex;
        } catch (RuntimeException ex) {
            throw NotifyApiGateway.unavailable("取回这条通知的内容", ex);
        }

        // 3. DEAD → PENDING，并写一条只针对这一条记录的重新投递消息。两步在同一个本地事务里
        transitionService.retryDead(record, payload);

        return sendRecordMapper.selectById(recordId);
    }

    // ====================================
    // SENDING 超时
    // ====================================

    @Override
    public int resetStaleSending(int staleMinutes) {
        // 1. 先查出来，再逐条处理。每一条的重置和重新投递在各自的事务里，互不影响
        List<Long> recordIds = sendRecordMapper.selectStaleSendingIds(staleMinutes, 100);
        int reset = 0;
        // 同一个请求可能有多条记录都卡住了，内容只向接入服务取一次
        Map<String, OutboxPayload> payloads = new HashMap<>();
        for (Long recordId : recordIds) {
            SendRecordDO record = sendRecordMapper.selectById(recordId);
            if (record == null) {
                continue;
            }
            if (transitionService.reconcileStale(record, staleMinutes)) {
                continue;
            }
            // 2. 重新投递要有这条通知的内容，向接入服务取。接入服务不在线时这一条这一轮不重置，下一轮再试：
            //    记录还是 SENDING，下一轮还会被查出来，不会漏
            OutboxPayload payload;
            try {
                payload = payloads.get(record.getRequestId());
                if (payload == null) {
                    payload = notifyApiGateway.payloadOf(record.getRequestId());
                    payloads.put(record.getRequestId(), payload);
                }
            } catch (ServiceException ex) {
                if (ex.getCode() == ErrorCode.NOT_FOUND.getCode()) {
                    log.error("[resetStaleSending][找不到通知请求，这条记录没法重发，只能跳过。recordId: {}]", recordId);
                    continue;
                }
                throw ex;
            } catch (RuntimeException ex) {
                log.warn("[resetStaleSending][接入服务不可用，记录 {} 这一轮不重置，下一轮再试。原因: {}]",
                        recordId, ex.toString());
                continue;
            }
            if (transitionService.resetStaleSending(recordId, staleMinutes, payload)) {
                reset++;
            }
        }
        return reset;
    }

    // 只有明确未建立连接时才自动重试。响应超时可能发生在 SMTP 已受理之后。
    private static boolean connectionRefused(org.springframework.mail.MailSendException mail) {
        var failures = mail.getFailedMessages().values();
        return failures.isEmpty() ? hasConnectFailure(mail)
                : failures.stream().allMatch(SendRecordServiceImpl::hasConnectFailure);
    }

    private static boolean hasConnectFailure(Throwable failure) {
        for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause()) {
            if (failure instanceof java.net.ConnectException) return true;
        }
        return false;
    }

    /** 处理一个接收人之后的结果 */
    private enum Outcome {
        UNCERTAIN,

        /**
         * 这次发送成功了
         */
        SENT,

        /**
         * 失败了，但值得重试：记录已退回 PENDING，需要 RocketMQ 重新投递
         */
        RETRY_LATER,

        /**
         * 没有发送，重试没有意义：记录已标成 FAILED
         */
        FAILED,

        /**
         * 没有发送，被规则拦下（频次去重）：记录已标成 FILTERED
         */
        FILTERED,

        /**
         * 这一次不发送，稍后再发（渠道限流、夜间屏蔽）：记录已退回 PENDING，并写了一条延迟的重新投递消息
         */
        DEFERRED,

        /**
         * 没有发送：记录已经处理过，或者被别的线程抢走了
         */
        SKIPPED
    }
}
