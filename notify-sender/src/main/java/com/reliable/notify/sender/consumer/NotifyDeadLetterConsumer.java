package com.reliable.notify.sender.consumer;

import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.service.record.SendRecordService;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

/**
 * 死信消费者：单独起一个消费组订阅 NotifyConsumer 的死信 Topic。
 *
 * 一条消息重试耗尽后，Broker 会把它从重试队列挪到「%DLQ% + 消费组名」这个 Topic。
 * 这里只做一件事：把对应的发送记录标成 DEAD，等人工通过 POST /admin/records/{id}/retry 补偿。
 * 绝对不要把死信转回原 Topic，否则又会开始一轮重试，形成循环
 */
@Component
public class NotifyDeadLetterConsumer {

    @Resource
    private SendRecordService sendRecordService;

    public void onMessage(OutboxPayload payload) {
        sendRecordService.markDead(payload);
    }
}
