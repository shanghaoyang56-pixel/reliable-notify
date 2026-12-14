package com.reliable.notify.sender.service.record;

import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.TextUtils;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.sender.service.outbox.SendOutboxWriter;
import jakarta.annotation.Resource;
import org.springframework.context.ApplicationEventPublisher;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

import static com.reliable.notify.sender.service.record.SendRecordStatus.DEAD;
import static com.reliable.notify.sender.service.record.SendRecordStatus.FAILED;
import static com.reliable.notify.sender.service.record.SendRecordStatus.FILTERED;
import static com.reliable.notify.sender.service.record.SendRecordStatus.PENDING;
import static com.reliable.notify.sender.service.record.SendRecordStatus.SENDING;
import static com.reliable.notify.sender.service.record.SendRecordStatus.SUCCESS;

/**
 * 发送记录的每一次状态变更都在这里完成：条件更新 + 写一条变更日志，两步在同一个事务里。
 *
 * 这个类单独抽出来，是因为 Spring 的事务要经过代理才生效，同一个类里方法互相调用是不算数的。
 * 业务判断（要不要发、失败了怎么办）在 SendRecordServiceImpl 里，这里只管「安全地改状态」
 *
 * 抢到 SENDING 的线程会拿到一个号（这次是第几次尝试）。之后它改这条记录时都要带上这个号，条件里多一句
 * AND attempts = 号。这个号是一道栅栏，挡的是下面这种情况：
 * 线程 A 调用渠道时卡住（很长的 GC 停顿、网络抖动）→ 超时任务把记录重置成 PENDING，线程 B 重发，记录重新进入 SENDING
 * → A 醒过来，拿着过时的结果来改状态。只判断 status = 'SENDING' 的话 A 能改成功：A 报的成功会盖住 B 还没出结果的发送；
 * A 报的失败会把 B 正在进行的发送打回 PENDING，B 成功之后改不动状态，这条通知会被再发一次。
 * 带上号之后 A 的号和 B 的号对不上，A 的写入被拒绝
 *
 * 「要重新投递」的消息（推迟、人工补偿、超时重发）写进的是发送服务自己的本地消息表 send_outbox，
 * 和改状态在同一个事务里；表归发送服务，所以这几步仍然是一个本地事务，不需要分布式事务
 */
@Service
@Slf4j
public class SendRecordTransitionService {

    /**
     * 比 fail_reason 列的长度（512）短一点，给后面拼接的文字留余量
     */
    private static final int REASON_MAX_LENGTH = 400;
    private static final int DETAIL_MAX_LENGTH = 1000;

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxWriter sendOutboxWriter;
    @Resource
    private Clock clock;
    @Resource
    private com.reliable.notify.sender.channel.SmsReceipts receipts;

    @Transactional(rollbackFor = Exception.class)
    public boolean reconcileStale(SendRecordDO record, int minutes) {
        boolean sms = "SMS".equals(record.getChannel());
        if (sms && !receipts.accepted(record.getRequestId(), record.getId())) return false;
        String to = sms ? SUCCESS.name() : SendRecordStatus.UNKNOWN.name();
        String detail = sms ? "短信回执已确认受理，补记成功" : "发送超时，渠道结果不确定，暂停重发";
        if (sendRecordMapper.reconcileStale(record.getId(), record.getAttempts(), minutes, to,
                sms ? "" : detail) != 0) {
            insertLog(record.getId(), record.getRequestId(), SENDING.name(), to, detail);
        }
        // 并发状态已变化时也不能继续走旧的重发分支。
        return true;
    }

    @Transactional(rollbackFor = Exception.class)
    public void markUnknown(Long id, String requestId, int attempt) {
        String reason = "SMTP 未能确认受理结果，等待人工核查";
        if (sendRecordMapper.finishSending(id, "UNKNOWN", reason, attempt) != 0) {
            insertLog(id, requestId, SENDING.name(), "UNKNOWN", reason);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public void resolveUnknown(long id, int attempt, boolean accepted, String evidence) {
        if (evidence == null || evidence.isBlank() || evidence.length() > 300) {
            throw new ServiceException(ErrorCode.BAD_REQUEST, "请提供 1 到 300 字的核查依据");
        }
        SendRecordDO record = sendRecordMapper.selectById(id);
        if (record == null) throw new ServiceException(ErrorCode.NOT_FOUND);
        String to = accepted ? SUCCESS.name() : DEAD.name();
        if (sendRecordMapper.resolveUnknown(id, attempt, to, accepted ? "" : "核实未受理，可人工补偿") != 1) {
            throw new ServiceException(ErrorCode.STATE_CONFLICT, "记录状态或尝试次数已变化");
        }
        insertLog(id, record.getRequestId(), "UNKNOWN", to, "人工核查：" + evidence);
    }

    @Resource
    private ApplicationEventPublisher events;

    /**
     * 第一次处理这条消息：插入一条 PENDING 记录。
     * (request_id, receiver, channel) 上有唯一索引，重复投递时会抛 DuplicateKeyException，由调用方处理
     */
    @Transactional(rollbackFor = Exception.class)
    public SendRecordDO createPendingRecord(String requestId, String channel, String receiver) {
        SendRecordDO record = new SendRecordDO();
        record.setRequestId(requestId);
        record.setChannel(channel);
        record.setReceiver(receiver);
        record.setStatus(PENDING.name());
        record.setFailReason("");
        record.setAttempts(0);
        sendRecordMapper.insert(record);
        insertLog(record.getId(), requestId, "", PENDING.name(), "第一次处理这条消息，创建发送记录");
        return record;
    }

    /**
     * 抢占：PENDING → SENDING，尝试次数加一
     *
     * @return 这一次发送的号（1、2、3…），之后改这条记录的状态都必须带上它；没抢到返回 null
     */
    @Transactional(rollbackFor = Exception.class)
    public Integer markSending(Long recordId, String requestId) {
        if (sendRecordMapper.markSending(recordId) == 0) {
            return null;
        }
        // 尝试次数是 SQL 里自增出来的，要读回来。上面的 UPDATE 已经锁住这一行，别的线程改不了，
        // 所以在同一个事务里读到的就是自己这次抢占拿到的号
        int attempt = sendRecordMapper.selectAttempts(recordId);
        // 说「准备」而不是「调用」，是因为抢到之后还有几道发送前的检查，没通过的不会真的调用渠道
        insertLog(recordId, requestId, PENDING.name(), SENDING.name(), "抢占成功，准备第 " + attempt + " 次调用渠道");
        return attempt;
    }

    /**
     * 发送成功：SENDING → SUCCESS
     *
     * @param attempt 抢占时拿到的号
     */
    @Transactional(rollbackFor = Exception.class)
    public void markSuccess(Long recordId, String requestId, int attempt) {
        if (sendRecordMapper.finishSending(recordId, SUCCESS.name(), null, attempt) == 0) {
            return;
        }
        insertLog(recordId, requestId, SENDING.name(), SUCCESS.name(), "发送成功");
    }

    /**
     * 发送失败：可重试的退回 PENDING 等下一次投递，不可重试的直接标 FAILED
     *
     * @param attempt 抢占时拿到的号
     */
    @Transactional(rollbackFor = Exception.class)
    public void markFailure(Long recordId, String requestId, int attempt, boolean retryable, String failReason) {
        String to = retryable ? PENDING.name() : FAILED.name();
        if (sendRecordMapper.finishSending(recordId, to, TextUtils.truncate(failReason, REASON_MAX_LENGTH), attempt) == 0) {
            return;
        }
        String detail = retryable
                ? "可重试的失败，等 RocketMQ 重新投递。" + failReason
                : "不可重试的失败，直接标 FAILED。" + failReason;
        insertLog(recordId, requestId, SENDING.name(), to, detail);
    }

    /**
     * 被规则拦下（频次去重）：SENDING → FILTERED，到此为止
     *
     * @param attempt 抢占时拿到的号
     * @param reason  拦下的原因，写进 fail_reason 和日志
     */
    @Transactional(rollbackFor = Exception.class)
    public void markFiltered(Long recordId, String requestId, int attempt, String reason) {
        if (sendRecordMapper.markFiltered(recordId, TextUtils.truncate(reason, REASON_MAX_LENGTH), attempt) == 0) {
            return;
        }
        insertLog(recordId, requestId, SENDING.name(), FILTERED.name(), "被规则拦下，没有发送。" + reason);
    }

    /**
     * 被限流：退回 PENDING，并写一条 send_outbox 消息，过了 delayMillis 毫秒再投递一次。
     *
     * 这里不走 RocketMQ 的消费重试，原因是重试次数有限（本项目只重试 3 次），渠道一直很忙的话，
     * 一条消息重试几次都没排上就会被送进死信队列。限流是「等一等再发」，不是「发失败了」。
     * 要等多久由调用方算（见 ChannelRateLimiter#nextDeferDelayMs）：默认按渠道配额排队
     *
     * @param payload 这条通知的消息体，重新投递时原样带上
     * @param attempt 抢占时拿到的号
     * @param reason  没能发送的原因，写进 fail_reason 和日志
     */
    @Transactional(rollbackFor = Exception.class)
    public void deferForRateLimit(OutboxPayload payload, SendRecordDO record, int attempt, String reason, long delayMillis) {
        defer(payload, record, attempt, reason, LocalDateTime.now(clock).plus(Duration.ofMillis(delayMillis)));
    }

    /**
     * 夜间屏蔽：退回 PENDING，到 retryAt 再投递一次
     *
     * @param payload 这条通知的消息体，重新投递时原样带上
     * @param attempt 抢占时拿到的号
     * @param reason  没能发送的原因，写进 fail_reason 和日志
     */
    @Transactional(rollbackFor = Exception.class)
    public void deferUntil(OutboxPayload payload, SendRecordDO record, int attempt, String reason, LocalDateTime retryAt) {
        defer(payload, record, attempt, reason, retryAt);
    }

    /**
     * 推迟：SENDING → PENDING，并写一条到 retryAt 才能投递的 send_outbox 消息。
     * 这一次没有调用渠道，所以尝试次数会被 deferSending 减回去；推迟次数加一
     */
    private void defer(OutboxPayload payload, SendRecordDO record, int attempt, String reason, LocalDateTime retryAt) {
        if (sendRecordMapper.deferSending(record.getId(), TextUtils.truncate(reason, REASON_MAX_LENGTH), attempt) == 0) {
            return;
        }
        // 推迟次数是 SQL 里自增出来的，这里用记录上的值加一算出「这是第几次」
        int times = record.getDeferCount() != null ? record.getDeferCount() + 1 : 1;
        String detail = "第 " + times + " 次推迟：" + reason + "，" + TIME.format(retryAt) + " 再重新投递";
        insertLog(record.getId(), record.getRequestId(), SENDING.name(), PENDING.name(), detail);
        // 同一件事也打到应用日志里。变更日志在库里，分不出是哪个实例处理的；应用日志是每个实例一份，能看得出
        log.info("[defer][记录 {}，requestId: {}，{}]", record.getId(), record.getRequestId(), detail);
        // 和改状态在同一个事务里：状态退回去了，就一定有一条消息会把它重新带回来
        sendOutboxWriter.insert(payload.forRecord(record.getId()), retryAt);
    }

    /** 首次建档前就已耗尽重试。直接写终态，避免暴露可被普通消费者抢占的 PENDING。 */
    @Transactional(rollbackFor = Exception.class)
    public boolean createMissingDeadRecord(String requestId, String channel, String receiver) {
        SendRecordDO record = new SendRecordDO();
        record.setRequestId(requestId);
        record.setChannel(channel);
        record.setReceiver(receiver);
        record.setStatus(DEAD.name());
        record.setAttempts(0);
        record.setFailReason("消息进入死信队列时没有发送记录，等待人工核查");
        try {
            sendRecordMapper.insert(record);
        } catch (org.springframework.dao.DuplicateKeyException concurrentInsert) {
            // 查询后已有其他消费者建档，不覆盖它的状态。
            return false;
        }
        insertLog(record.getId(), requestId, "", DEAD.name(), record.getFailReason());
        return true;
    }

    /**
     * 进死信：还没到终态的记录改成 DEAD，等人工补偿
     *
     * @return false 表示记录的状态已经变了（比如刚好发送成功了），没有改成 DEAD
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean markDead(SendRecordDO record) {
        if ("EMAIL".equals(record.getChannel()) && SENDING.name().equals(record.getStatus())) {
            markUnknown(record.getId(), record.getRequestId(), record.getAttempts());
            return false;
        }
        String reason = "重试次数耗尽，消息进入死信队列";
        if (record.getFailReason() != null && !record.getFailReason().isEmpty()) {
            reason += "。最后一次失败：" + record.getFailReason();
        }
        if (sendRecordMapper.markDead(record.getId(), TextUtils.truncate(reason, REASON_MAX_LENGTH)) == 0) {
            return false;
        }
        insertLog(record.getId(), record.getRequestId(), record.getStatus(), DEAD.name(), "消息进入死信队列，等待人工补偿");
        return true;
    }

    /**
     * 人工补偿：DEAD → PENDING，并写一条 send_outbox 消息只针对这一条记录重新投递。
     * 条件更新：只有仍然处于 DEAD 的记录才能被补偿，避免两个人同时点、或者补偿一条正在发送的记录
     *
     * @param payload 这个请求最初提交时的消息体，由调用方从接入服务取回来
     * @throws ServiceException 记录的当前状态不是 DEAD
     */
    @Transactional(rollbackFor = Exception.class)
    public void retryDead(SendRecordDO record, OutboxPayload payload) {
        if (sendRecordMapper.casStatus(record.getId(), DEAD.name(), PENDING.name(), "") == 0) {
            throw new ServiceException(ErrorCode.STATE_CONFLICT,
                    "只有 DEAD 状态的记录可以人工补偿，当前状态：" + record.getStatus());
        }
        insertLog(record.getId(), record.getRequestId(), DEAD.name(), PENDING.name(),
                "人工补偿：重置为 PENDING，并重新写入 outbox");
        // 和上一步在同一个事务里，之后走的和正常消息是同一条投递链路
        sendOutboxWriter.insert(payload.forRecord(record.getId()), null);
    }

    /**
     * SENDING 超时：重置为 PENDING，并写一条 send_outbox 消息把它重新发一遍。
     * 仅用于尚无受理回执的模拟短信。并发到达的旧调用由供应商幂等键兜底。
     * 重置之后原来的线程如果又回来改状态，会因为号对不上被拒绝，见类上的说明
     *
     * @param payload 这个请求最初提交时的消息体，由调用方从接入服务取回来
     * @return false 表示记录的状态已经变了，不需要重发
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean resetStaleSending(Long recordId, int staleMinutes, OutboxPayload payload) {
        SendRecordDO current = sendRecordMapper.selectById(recordId);
        if (current == null || !"SMS".equals(current.getChannel())) return false;
        int updated = sendRecordMapper.reconcileStale(recordId, current.getAttempts(), staleMinutes, PENDING.name(),
                "SENDING 超过 " + staleMinutes + " 分钟没有结果，疑似消费者在发送途中崩溃");
        if (updated == 0) {
            return false;
        }
        SendRecordDO record = sendRecordMapper.selectById(recordId);
        insertLog(recordId, record.getRequestId(), SENDING.name(), PENDING.name(),
                "SENDING 超过 " + staleMinutes + " 分钟没有结果，已经重置并重新投递");
        sendOutboxWriter.insert(payload.forRecord(recordId), null);
        return true;
    }

    private void insertLog(Long recordId, String requestId, String fromStatus, String toStatus, String detail) {
        SendRecordLogDO sendRecordLog = new SendRecordLogDO();
        sendRecordLog.setRecordId(recordId);
        sendRecordLog.setRequestId(requestId);
        sendRecordLog.setFromStatus(fromStatus);
        sendRecordLog.setToStatus(toStatus);
        sendRecordLog.setDetail(TextUtils.truncate(detail, DETAIL_MAX_LENGTH));
        sendRecordLogMapper.insert(sendRecordLog);
        events.publishEvent(new SenderMetrics.Transition(fromStatus, toStatus));
    }
}
