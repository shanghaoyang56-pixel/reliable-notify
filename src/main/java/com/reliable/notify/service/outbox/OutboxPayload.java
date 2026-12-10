package com.reliable.notify.service.outbox;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * 投递到 MQ 的消息体。
 *
 * 普通消息只带 requestId 和 bizKey：消费者拿到后按 requestId 回表读 notify_request，
 * 一是以数据库为准，二是消息体不会和库里的数据不一致。
 * 人工补偿、SENDING 超时重发的消息额外带 recordId，表示只重发这一条发送记录
 *
 * @param recordId 为空表示处理这个请求的全部接收人；不为空表示只处理这一条 send_record
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OutboxPayload(String requestId, String bizKey, Long recordId) {

    public OutboxPayload(String requestId, String bizKey) {
        this(requestId, bizKey, null);
    }
}
