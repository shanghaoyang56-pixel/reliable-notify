package com.reliable.notify.api.service.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import jakarta.annotation.Resource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 往本地消息表写一条待投递的消息。
 *
 * 注意：调用方要负责事务，让「写业务数据」和「写 outbox」要么一起成功要么一起回滚
 *
 * 单体时人工补偿、SENDING 超时重发、被限流或夜间屏蔽后的延迟重投也往这张表里写。
 * 拆分后那些消息由发送服务写进它自己的本地消息表 send_outbox（那几步要和改发送记录的状态在同一个事务里，
 * 而发送服务的账号没有这张表的权限），这里只剩「提交通知」这一个入口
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
     * @param payload 消息体，带发送所需的全部数据
     */
    public void insert(OutboxPayload payload) {
        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(payload.requestId());
        outbox.setTopic(topic);
        try {
            outbox.setPayload(objectMapper.writeValueAsString(payload));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("序列化 outbox 消息体失败", ex);
        }
        // next_retry_at 不赋值：这一列交给数据库的默认值（当前时间），转发器下一轮就会扫到
        outboxMessageMapper.insert(outbox);
    }
}
