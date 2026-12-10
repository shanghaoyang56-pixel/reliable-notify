package com.reliable.notify.service.record;

import com.reliable.notify.common.TextUtils;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import com.reliable.notify.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.dal.mysql.SendRecordMapper;
import com.reliable.notify.service.outbox.OutboxWriter;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import static com.reliable.notify.service.record.SendRecordStatus.DEAD;
import static com.reliable.notify.service.record.SendRecordStatus.FAILED;
import static com.reliable.notify.service.record.SendRecordStatus.PENDING;
import static com.reliable.notify.service.record.SendRecordStatus.SENDING;
import static com.reliable.notify.service.record.SendRecordStatus.SUCCESS;

/**
 * 发送记录的每一次状态变更都在这里完成：条件更新 + 写一条变更日志，两步在同一个事务里。
 *
 * 这个类单独抽出来，是因为 Spring 的事务要经过代理才生效，同一个类里方法互相调用是不算数的。
 * 业务判断（要不要发、失败了怎么办）在 SendRecordServiceImpl 里，这里只管「安全地改状态」
 */
@Service
public class SendRecordTransitionService {

    /**
     * 比 fail_reason 列的长度（512）短一点，给后面拼接的文字留余量
     */
    private static final int REASON_MAX_LENGTH = 400;
    private static final int DETAIL_MAX_LENGTH = 1000;

    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private OutboxWriter outboxWriter;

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
     * @return false 表示没抢到，别的线程正在处理这条记录
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean markSending(Long recordId, String requestId, int attempt) {
        if (sendRecordMapper.markSending(recordId) == 0) {
            return false;
        }
        insertLog(recordId, requestId, PENDING.name(), SENDING.name(), "第 " + attempt + " 次调用渠道");
        return true;
    }

    /**
     * 发送成功：SENDING → SUCCESS
     */
    @Transactional(rollbackFor = Exception.class)
    public void markSuccess(Long recordId, String requestId) {
        if (sendRecordMapper.casStatus(recordId, SENDING.name(), SUCCESS.name(), null) == 0) {
            return;
        }
        insertLog(recordId, requestId, SENDING.name(), SUCCESS.name(), "发送成功");
    }

    /**
     * 发送失败：可重试的退回 PENDING 等下一次投递，不可重试的直接标 FAILED
     */
    @Transactional(rollbackFor = Exception.class)
    public void markFailure(Long recordId, String requestId, boolean retryable, String failReason) {
        String to = retryable ? PENDING.name() : FAILED.name();
        if (sendRecordMapper.casStatus(recordId, SENDING.name(), to, TextUtils.truncate(failReason, REASON_MAX_LENGTH)) == 0) {
            return;
        }
        String detail = retryable
                ? "可重试的失败，等 RocketMQ 重新投递。" + failReason
                : "不可重试的失败，直接标 FAILED。" + failReason;
        insertLog(recordId, requestId, SENDING.name(), to, detail);
    }

    /**
     * 进死信：还没到终态的记录改成 DEAD，等人工补偿
     *
     * @return false 表示记录的状态已经变了（比如刚好发送成功了），没有改成 DEAD
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean markDead(SendRecordDO record) {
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
     * SENDING 超时：重置为 PENDING，并写一条 outbox 消息把它重新发一遍。
     * 只有「刚好发完、还没来得及改状态就崩溃」的情况会走到这里，所以极小概率会重复发送，这是可以接受的代价
     *
     * @return false 表示记录的状态已经变了，不需要重发
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean resetStaleSending(Long recordId, int staleMinutes) {
        int updated = sendRecordMapper.casStatus(recordId, SENDING.name(), PENDING.name(),
                "SENDING 超过 " + staleMinutes + " 分钟没有结果，疑似消费者在发送途中崩溃");
        if (updated == 0) {
            return false;
        }
        SendRecordDO record = sendRecordMapper.selectById(recordId);
        insertLog(recordId, record.getRequestId(), SENDING.name(), PENDING.name(),
                "SENDING 超过 " + staleMinutes + " 分钟没有结果，已经重置并重新投递");
        outboxWriter.insert(record.getRequestId(), null, recordId);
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
    }
}
