package com.reliable.notify.sender.consumer;

import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.service.record.SendRecordService;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

/**
 * 通知消费者：处理 outbox 转发器投递过来的消息。
 *
 * 消费失败的重试不自己写循环，直接用 RocketMQ 的消费重试：
 * onMessage 正常返回 = 确认消费；抛异常 = 让 Broker 按延迟级别重新投递。
 * 重试耗尽后消息进入死信队列，由 NotifyDeadLetterConsumer 处理。
 *
 * 消费者的启动、重试、关闭由 ResilientRocketMQConsumer 负责
 */
@Component
public class NotifyConsumer {

    @Resource
    private SendRecordService sendRecordService;

    public void onMessage(OutboxPayload payload) {
        sendRecordService.consume(payload);
    }
}
