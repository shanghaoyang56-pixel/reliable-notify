package com.reliable.notify.e2e.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.EnvFile;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 完整链路：提交（接入服务）→ outbox → 转发器 → RocketMQ → 消费者（发送服务）→ 邮件渠道
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class OutboxRelayComposeTest extends ComposeTestBase {

    private static final String NAME_SERVER = "127.0.0.1:" + EnvFile.getInt("ROCKETMQ_NAMESRV_PORT", 9876);
    private static final String TOPIC = "notify-send-topic";

    private DefaultMQPushConsumer consumer;
    private final BlockingQueue<MessageExt> received = new LinkedBlockingQueue<>();

    @BeforeEach
    void startConsumer() throws MQClientException {
        // 临时起一个消费者，专门用来验证「消息确实到了 Broker，而且能被消费到」
        consumer = new DefaultMQPushConsumer("it-verify-" + UUID.randomUUID().toString().substring(0, 8));
        consumer.setNamesrvAddr(NAME_SERVER);
        // 全新的消费组从最早的消息开始消费：这样不怕「消费者还没就绪，消息就已经发出去」的时序问题
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(TOPIC, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            received.addAll(msgs);
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
    }

    @AfterEach
    void shutdownConsumer() {
        if (consumer != null) {
            consumer.shutdown();
        }
    }

    @Test
    void testSubmittedMessageIsRelayedToRocketMq() throws Exception {
        // 1. 提交通知：接口只落库，立即返回
        String requestId = postSend("compose-relay");

        // 2. 转发器在后台把它投递到 MQ：outbox 状态变成 SENT
        await(() -> "SENT".equals(outboxStatus(requestId)), Duration.ofSeconds(15),
                () -> "outbox 没有变成 SENT，实际状态：" + outboxStatus(requestId));

        // 3. 消费者收到了这条消息，内容就是 outbox 里存的 payload
        MessageExt message = awaitMessage(requestId, Duration.ofSeconds(30));
        OutboxPayload payload = new ObjectMapper().readValue(
                new String(message.getBody(), StandardCharsets.UTF_8), OutboxPayload.class);
        assertEquals(requestId, payload.requestId());
        // 消息的 Keys 就是 requestId：排查问题时可以直接按它到 RocketMQ 里查
        assertEquals(requestId, message.getKeys());

        // 4. 没有故障注入时，同一条消息只投递一次：再观察 2 秒，确认没有第二份
        int duplicates = countMessages(requestId, Duration.ofSeconds(2));
        assertEquals(0, duplicates, "同一条消息被投递了 " + (duplicates + 1) + " 次");

        // 5. 消费者发送成功，对账
        awaitAllTerminal(Duration.ofSeconds(30));
        assertReconciled();
    }

    /**
     * 等消费者收到指定 requestId 的消息。消费者会收到 Topic 里更早的消息，所以按 Keys 过滤
     */
    private MessageExt awaitMessage(String requestId, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            MessageExt message = received.poll(200, TimeUnit.MILLISECONDS);
            if (message != null && requestId.equals(message.getKeys())) {
                return message;
            }
        }
        fail("消费者没有收到 requestId = " + requestId + " 的消息");
        return null;
    }

    /**
     * 在一段时间内继续收消息，统计其中指定 requestId 的消息有几条
     */
    private int countMessages(String requestId, Duration window) throws InterruptedException {
        long deadline = System.nanoTime() + window.toNanos();
        int count = 0;
        while (System.nanoTime() < deadline) {
            MessageExt message = received.poll(200, TimeUnit.MILLISECONDS);
            if (message != null && requestId.equals(message.getKeys())) {
                count++;
            }
        }
        return count;
    }
}
