package com.reliable.notify.service.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import jakarta.annotation.Resource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 往本地消息表写一条待投递的消息。
 *
 * 正常提交、人工补偿、SENDING 超时重发，最后都经过这里，所以它们走的是同一条投递链路。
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
     * @param requestId 请求号
     * @param bizKey    业务键，只用于排查问题时肉眼辨认，可以为空
     * @param recordId  为空表示投递给这个请求的全部接收人，否则只针对这一条发送记录
     */
    public void insert(String requestId, String bizKey, Long recordId) {
        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic(topic);
        try {
            outbox.setPayload(objectMapper.writeValueAsString(new OutboxPayload(requestId, bizKey, recordId)));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("序列化 outbox 消息体失败", ex);
        }
        outboxMessageMapper.insert(outbox);
    }
}
