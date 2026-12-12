package com.reliable.notify.sender.framework.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.sender.consumer.NotifyConsumer;
import com.reliable.notify.sender.consumer.NotifyDeadLetterConsumer;
import com.reliable.notify.sender.consumer.ResilientRocketMQConsumer;
import com.reliable.notify.common.mq.OutboxPayload;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;

/**
 * 组装两个 RocketMQ 消费者：通知消费者，和它的死信消费者。
 * 启动、失败重试、关闭交给 ResilientRocketMQConsumer
 */
@Configuration
@Slf4j
public class RocketMQConsumerConfig {

    /**
     * RocketMQ 的约定：消费组 xxx 的死信 Topic 叫 %DLQ%xxx
     */
    private static final String DLQ_TOPIC_PREFIX = "%DLQ%";

    @Value("${rocketmq.name-server}")
    private String nameServer;
    @Value("${notify.topic}")
    private String topic;
    @Value("${notify.consumer-group}")
    private String consumerGroup;
    @Value("${notify.dlq-consumer-group}")
    private String dlqConsumerGroup;
    @Value("${notify.consumer.max-reconsume-times}")
    private int maxReconsumeTimes;
    @Value("${notify.consumer.start-retry-seconds}")
    private long startRetrySeconds;

    @Resource
    private ObjectMapper objectMapper;

    @Bean
    public ResilientRocketMQConsumer notifyConsumerLifecycle(NotifyConsumer notifyConsumer) {
        return new ResilientRocketMQConsumer(consumerGroup,
                () -> createConsumer(consumerGroup, topic, notifyConsumer::onMessage), startRetrySeconds);
    }

    @Bean
    public ResilientRocketMQConsumer notifyDeadLetterConsumerLifecycle(NotifyDeadLetterConsumer deadLetterConsumer) {
        return new ResilientRocketMQConsumer(dlqConsumerGroup,
                () -> createConsumer(dlqConsumerGroup, DLQ_TOPIC_PREFIX + consumerGroup, deadLetterConsumer::onMessage),
                startRetrySeconds);
    }

    private DefaultMQPushConsumer createConsumer(String group, String subscribeTopic, PayloadHandler handler) {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(nameServer);
        // 消费失败最多重试几次。配合 broker.conf 里调短的延迟级别，重试间隔是 2 秒、5 秒、10 秒。
        // 重试耗尽后消息进入死信队列
        consumer.setMaxReconsumeTimes(maxReconsumeTimes);
        // 全新的消费组从 Topic 里最早的消息开始消费，而不是从「消费者启动那一刻」开始。
        // 否则首次部署时，比消费者先到 Topic 的消息会被跳过。已经有消费进度的组不受影响，仍然从上次的位置继续
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        try {
            consumer.subscribe(subscribeTopic, "*");
        } catch (MQClientException ex) {
            throw new IllegalStateException("订阅 Topic 失败：" + subscribeTopic, ex);
        }
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                try {
                    OutboxPayload payload = objectMapper.readValue(
                            new String(message.getBody(), StandardCharsets.UTF_8), OutboxPayload.class);
                    handler.handle(payload);
                } catch (Exception ex) {
                    // 返回 RECONSUME_LATER = 让 Broker 稍后重新投递这条消息。
                    // 连消息体都解析不了的情况也走这里：重试耗尽后进死信，而不是被悄悄丢掉
                    log.warn("[onMessage][消费失败，等待 Broker 重新投递。topic: {}, requestId(keys): {}]",
                            message.getTopic(), message.getKeys(), ex);
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        return consumer;
    }

    /**
     * 处理一条消息：正常返回表示确认消费，抛异常表示让 Broker 重新投递
     */
    @FunctionalInterface
    public interface PayloadHandler {

        void handle(OutboxPayload payload) throws Exception;
    }
}
