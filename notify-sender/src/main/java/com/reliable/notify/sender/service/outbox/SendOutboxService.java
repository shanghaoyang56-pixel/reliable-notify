package com.reliable.notify.sender.service.outbox;

public interface SendOutboxService {

    /**
     * 转发一批 send_outbox 里 NEW 状态的消息到 RocketMQ
     *
     * @return 本批成功投递的条数
     */
    int relayBatch();
}
