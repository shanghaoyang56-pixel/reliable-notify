package com.reliable.notify.common.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import jakarta.annotation.Resource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import com.reliable.notify.common.mq.OutboxPayload;

/**
 * 往本地消息表写一条待投递的消息。
 *
 * 正常提交、人工补偿、SENDING 超时重发、被限流或夜间屏蔽后的延迟重投，最后都经过这里，
 * 所以它们走的是同一条投递链路。
 * 注意：调用方要负责事务，让「写业务数据」和「写 outbox」要么一起成功要么一起回滚
 */
@Component
public class OutboxWriter {

    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private ObjectMapper objectMapper;

    @Value("${notify.topic}")
    private String topic;

    /**
     * 写一条立刻可以投递的消息
     *
     * @param requestId 请求号
     * @param bizKey    业务键，只用于排查问题时肉眼辨认，可以为空
     * @param recordId  为空表示投递给这个请求的全部接收人，否则只针对这一条发送记录
     */
    public void insert(String requestId, String bizKey, Long recordId) {
        insert(requestId, bizKey, recordId, null);
    }

    /**
     * @param requestId  请求号
     * @param bizKey     业务键，只用于排查问题时肉眼辨认，可以为空
     * @param recordId   为空表示投递给这个请求的全部接收人，否则只针对这一条发送记录
     * @param nextRetryAt 最早可以投递的时间。为 null 表示立刻可以投递，这一列用数据库的默认值（当前时间）。
     *                    转发器只扫 next_retry_at 已经到了的行，所以把时间设在未来，就是一条延迟投递的消息
     */
    public void insert(String requestId, String bizKey, Long recordId, LocalDateTime nextRetryAt) {
        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic(topic);
        try {
            outbox.setPayload(objectMapper.writeValueAsString(new OutboxPayload(requestId, bizKey, recordId)));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("序列化 outbox 消息体失败", ex);
        }
        // 为 null 时不赋值：这一列交给数据库的默认值（当前时间）。
        // 这一列只精确到秒，毫秒在这里截掉。不截的话 MySQL 会做四舍五入，存进去的时间可能比算出来的晚一秒
        outbox.setNextRetryAt(nextRetryAt != null ? nextRetryAt.withNano(0) : null);
        outboxMessageMapper.insert(outbox);
    }
}
