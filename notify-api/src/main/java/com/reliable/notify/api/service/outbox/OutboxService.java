package com.reliable.notify.api.service.outbox;

public interface OutboxService {

    /**
     * 转发一批 NEW 状态的消息到 RocketMQ
     *
     * @return 本批成功投递的条数
     */
    int relayBatch();
}
