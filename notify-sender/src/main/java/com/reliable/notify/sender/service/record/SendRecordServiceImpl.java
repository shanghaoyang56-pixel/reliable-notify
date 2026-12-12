package com.reliable.notify.sender.service.record;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.channel.ChannelHandler;
import com.reliable.notify.sender.channel.ChannelSendException;
import com.reliable.notify.sender.channel.SendMessage;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import com.reliable.notify.common.notify.NotifyRequestJsonParser;
import com.reliable.notify.sender.service.dedup.DedupTicket;
import com.reliable.notify.sender.service.dedup.FrequencyDeduper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.outbox.OutboxWriter;
import com.reliable.notify.sender.service.quiet.QuietHours;
import com.reliable.notify.sender.service.ratelimit.ChannelRateLimiter;
import com.reliable.notify.sender.service.template.TemplateRenderer;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
@Slf4j
public class SendRecordServiceImpl implements SendRecordService {

    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private NotifyTemplateMapper notifyTemplateMapper;
    @Resource
    private OutboxWriter outboxWriter;
    @Resource
    private SendRecordTransitionService transitionService;
    @Resource
    private TemplateRenderer templateRenderer;
    @Resource
    private ChannelErrorClassifier errorClassifier;
    @Resource
    private NotifyRequestJsonParser requestJsonParser;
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
        // 1. 取出通知请求。找不到的话重试也没有用，记错误日志后丢弃
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getRequestId, payload.requestId()));
        if (request == null) {
            log.error("[consume][找不到通知请求，这条消息只能丢弃。requestId: {}]", payload.requestId());
            return;
        }
        NotifyTemplateDO template = notifyTemplateMapper.selectOne(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).eq(NotifyTemplateDO::getCode, request.getTemplateCode()));

        // 2. 确定要处理哪些接收人：普通消息是请求里的全部接收人，补偿消息只针对一条发送记录
        List<String> receivers;
        if (payload.recordId() != null) {
            SendRecordDO target = sendRecordMapper.selectById(payload.recordId());
            if (target == null || !target.getRequestId().equals(request.getRequestId())) {
                log.error("[consume][补偿消息指向的发送记录不存在，只能丢弃。recordId: {}]", payload.recordId());
                return;
            }
            receivers = List.of(target.getReceiver());
        } else {
            receivers = requestJsonParser.receivers(request);
        }

        // 3. 逐个接收人处理。只要有一个人是「可重试的失败」，整条消息就抛异常，让 RocketMQ 稍后重新投递。
        //    重新投递时，已经成功的接收人会被状态机跳过，不会重复发送
        boolean needRetry = false;
        for (String receiver : receivers) {
            if (processReceiver(request, template, receiver) == Outcome.RETRY_LATER) {
                needRetry = true;
            }
        }
        if (needRetry) {
            throw new RetryableSendException("有接收人发送失败且可以重试。requestId: " + payload.requestId());
        }
    }

    /**
     * 处理一个接收人
     */
    private Outcome processReceiver(NotifyRequestDO request, NotifyTemplateDO template, String receiver) {
        String requestId = request.getRequestId();
        Channel channel;
        try {
            channel = Channel.valueOf(request.getChannel());
        } catch (IllegalArgumentException ex) {
            // 数据有问题，重试没有意义
            log.error("[processReceiver][通知请求的渠道无法识别，只能丢弃。requestId: {}，渠道: {}]",
                    requestId, request.getChannel());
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
        Optional<LocalDateTime> quietUntil = quietHours.shouldDefer(template);
        if (quietUntil.isPresent()) {
            transitionService.deferUntil(record, attempt, quietHours.reason(), quietUntil.get());
            return Outcome.DEFERRED;
        }

        // 4.2 频次去重：给这次发送占一个名额。占不到说明这个接收人最近收到的太多了，不再发
        DedupTicket ticket = frequencyDeduper.reserve(template, receiver, record.getId());
        if (!ticket.allowed()) {
            transitionService.markFiltered(record.getId(), requestId, attempt, ticket.reason());
            return Outcome.FILTERED;
        }

        // 4.3 渠道限流：拿不到令牌。这不算发送失败，不占 RocketMQ 的重试次数，退回去等一会儿再投递。
        //     越是反复被推迟，等得越久
        if (!rateLimiter.tryAcquire(channel)) {
            // 名额先还回去，下一次重新处理时会重新占
            ticket.release();
            int timesDeferred = (record.getDeferCount() != null ? record.getDeferCount() : 0) + 1;
            transitionService.deferForRateLimit(record, attempt,
                    "渠道限流（" + rateLimiter.describeRule(channel) + "），没有发送", rateLimiter.nextDeferDelayMs(timesDeferred));
            return Outcome.DEFERRED;
        }

        // 5. 渲染并发送
        try {
            ChannelHandler handler = handlers.get(channel);
            if (handler == null) {
                throw new ChannelSendException(false, "没有「" + channel + "」渠道的处理器");
            }
            if (template == null) {
                throw new ChannelSendException(false, "模板不存在：" + request.getTemplateCode());
            }
            Map<String, Object> params = requestJsonParser.params(request);
            String title = templateRenderer.render(template.getTitle(), params);
            String content = templateRenderer.render(template.getContent(), params);
            // 把最终要发的内容记下来，排查问题时能直接看到发了什么
            sendRecordMapper.updateContent(record.getId(), content);
            handler.send(new SendMessage(record.getId(), requestId, receiver, title, content));
        } catch (Exception ex) {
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
            records = target != null ? List.of(target) : List.of();
        } else {
            records = sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                    .eq(SendRecordDO::getRequestId, payload.requestId()));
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
        log.warn("[markDead][消息进入死信队列。requestId: {}，共 {} 条发送记录，其中 {} 条标为 DEAD]",
                payload.requestId(), records.size(), marked);
    }

    // ====================================
    // 人工补偿
    // ====================================

    @Override
    @Transactional(rollbackFor = Exception.class)
    public SendRecordDO retryDeadRecord(Long recordId) {
        // 1. 校验记录存在
        SendRecordDO record = sendRecordMapper.selectById(recordId);
        if (record == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "发送记录不存在：" + recordId);
        }
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getRequestId, record.getRequestId()));

        // 2. DEAD → PENDING。条件更新：只有仍然处于 DEAD 的记录才能被补偿，避免两个人同时点、或者补偿一条正在发送的记录
        if (sendRecordMapper.casStatus(recordId, SendRecordStatus.DEAD.name(), SendRecordStatus.PENDING.name(), "") == 0) {
            throw new ServiceException(ErrorCode.STATE_CONFLICT,
                    "只有 DEAD 状态的记录可以人工补偿，当前状态：" + record.getStatus());
        }
        SendRecordLogDO sendRecordLog = new SendRecordLogDO();
        sendRecordLog.setRecordId(recordId);
        sendRecordLog.setRequestId(record.getRequestId());
        sendRecordLog.setFromStatus(SendRecordStatus.DEAD.name());
        sendRecordLog.setToStatus(SendRecordStatus.PENDING.name());
        sendRecordLog.setDetail("人工补偿：重置为 PENDING，并重新写入 outbox");
        sendRecordLogMapper.insert(sendRecordLog);

        // 3. 重新写一条 outbox 消息，只针对这一条记录。和上一步在同一个事务里，复用模块 1 的投递链路
        outboxWriter.insert(record.getRequestId(), request != null ? request.getBizKey() : null, recordId);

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
        for (Long recordId : recordIds) {
            if (transitionService.resetStaleSending(recordId, staleMinutes)) {
                reset++;
            }
        }
        return reset;
    }

    /**
     * 处理一个接收人之后的结果
     */
    private enum Outcome {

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
         * 这一次不发送，稍后再发（渠道限流、夜间屏蔽）：记录已退回 PENDING，并写了一条延迟的 outbox 消息
         */
        DEFERRED,

        /**
         * 没有发送：记录已经处理过，或者被别的线程抢走了
         */
        SKIPPED
    }
}
