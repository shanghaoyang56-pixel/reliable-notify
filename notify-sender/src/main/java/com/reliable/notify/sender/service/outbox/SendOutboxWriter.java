package com.reliable.notify.sender.service.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import jakarta.annotation.Resource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 往发送服务自己的本地消息表写一条待投递的消息。
 *
 * 被渠道限流、被夜间屏蔽、人工补偿、SENDING 超时重发，都是「把发送记录退回 PENDING，过一会儿再投递一次」：
 * 改状态和写这张表必须在同一个本地事务里，状态退回去了就一定有一条消息会把它重新带回来。
 * 单体时写的是接入服务的 outbox_message，拆分后发送服务的账号没有那张表的权限，所以有了这张表
 *
 * 注意：调用方要负责事务
 */
@Component
public class SendOutboxWriter {

    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;
    @Resource
    private ObjectMapper objectMapper;

    @Value("${notify.topic}")
    private String topic;

    /**
     * 写一条延迟投递的消息
     *
     * @param payload     消息体，带发送所需的全部数据；recordId 不为空时表示只针对那一条发送记录
     * @param nextRetryAt 最早可以投递的时间。为 null 表示立刻可以投递，这一列用数据库的默认值（当前时间）。
     *                    转发器只扫 next_retry_at 已经到了的行，所以把时间设在未来，就是一条延迟投递的消息
     */
    public void insert(OutboxPayload payload, LocalDateTime nextRetryAt) {
        SendOutboxMessageDO outbox = new SendOutboxMessageDO();
        outbox.setRequestId(payload.requestId());
        outbox.setTopic(topic);
        try {
            outbox.setPayload(objectMapper.writeValueAsString(payload));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("序列化 send_outbox 消息体失败", ex);
        }
        // 为 null 时不赋值：这一列交给数据库的默认值（当前时间）。
        // 这一列只精确到秒，毫秒在这里截掉。不截的话 MySQL 会做四舍五入，存进去的时间可能比算出来的晚一秒
        outbox.setNextRetryAt(nextRetryAt != null ? nextRetryAt.withNano(0) : null);
        sendOutboxMessageMapper.insert(outbox);
    }
}
