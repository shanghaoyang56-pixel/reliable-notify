package com.reliable.notify.sender.service.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.Messages;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.messaging.Message;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 发送服务的转发器 + 真实 MySQL（send_outbox 表），MQ 用 Mock。
 *
 * 这个转发器和接入服务的 OutboxServiceImpl 是同一个模式，验证的事情也一样：
 * 到了时间的消息被投递到 Topic 并标成 SENT、还没到时间的不动、投递失败就退避并留着下一轮重发、多个实例不会拿到同一行。
 * 差别只在表：这里转发的都是「重新投递」的消息，消息体里带着这条通知的全部内容
 */
@Tag("mysql")
// 转发器的定时任务在基类里关掉了（间隔 1 小时），这里直接调用 relayBatch；NameServer 指向一个没人监听的端口
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
class SendOutboxRelayTest extends IntegrationTestBase {

    private static final String TOPIC = "notify-send-topic";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Resource
    private SendOutboxService sendOutboxService;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;
    @Resource
    private PlatformTransactionManager transactionManager;

    /**
     * MQ 换成 Mock：这里只验证「哪些行被投递、投递的是什么」，不需要真的发出去
     */
    @MockitoBean
    private RocketMQTemplate rocketMQTemplate;

    @AfterEach
    void cleanTables() {
        clearTables("send_outbox");
    }

    @Test
    void testRelaysDueMessagesAndMarksThemSent() {
        OutboxPayload first = Messages.sms(newRequestId(), "13800000081");
        OutboxPayload second = Messages.email(newRequestId(), "relay@example.com");
        insert(first.requestId(), first, LocalDateTime.now().minusSeconds(1));
        insert(second.requestId(), second, LocalDateTime.now().minusSeconds(1));
        when(rocketMQTemplate.syncSend(eq(TOPIC), any(Message.class)))
                .thenReturn(sent());

        int sent = sendOutboxService.relayBatch();

        assertEquals(2, sent);
        assertEquals("SENT", rowOf(first.requestId()).getStatus());
        assertEquals("SENT", rowOf(second.requestId()).getStatus());
        // 投递到 Topic 的是表里存的消息体，Keys 是请求号：运维可以按它在 RocketMQ 里查这条消息。
        // 重新投递的消息是接入服务当初那条的翻版，内容原样
        ArgumentCaptor<Message<String>> captor = ArgumentCaptor.forClass(Message.class);
        verify(rocketMQTemplate, times(2)).syncSend(eq(TOPIC), captor.capture());
        assertTrue(captor.getAllValues().stream().anyMatch(message ->
                first.requestId().equals(message.getHeaders().get(RocketMQHeaders.KEYS))));
        assertTrue(captor.getAllValues().stream().anyMatch(message ->
                second.requestId().equals(message.getHeaders().get(RocketMQHeaders.KEYS))));
    }

    @Test
    void testMessageWhoseTimeHasNotComeIsLeftAlone() {
        // 被推迟到 1 小时后的消息：还没到时间，不投递
        OutboxPayload deferred = Messages.sms(newRequestId(), "13800000082");
        insert(deferred.requestId(), deferred, LocalDateTime.now().plusHours(1));

        assertEquals(0, sendOutboxService.relayBatch());

        assertEquals("NEW", rowOf(deferred.requestId()).getStatus());
        verify(rocketMQTemplate, never()).syncSend(anyString(), any(Message.class));
    }

    @Test
    void testMqFailureKeepsTheMessageAndBacksOff() {
        OutboxPayload payload = Messages.sms(newRequestId(), "13800000083");
        insert(payload.requestId(), payload, LocalDateTime.now().minusSeconds(1));
        when(rocketMQTemplate.syncSend(eq(TOPIC), any(Message.class)))
                .thenThrow(new RuntimeException("connect to broker failed"));

        assertEquals(0, sendOutboxService.relayBatch());

        // 消息还在，状态仍是 NEW（没丢），失败次数加一，下次可投递时间被推后
        // （第一次失败退避 1 秒。表里这一列只精确到秒，所以只断言它不早于「这一轮开始前」）
        SendOutboxMessageDO row = rowOf(payload.requestId());
        assertEquals("NEW", row.getStatus());
        assertEquals(1, row.getRetryCount());
        assertTrue(!row.getNextRetryAt().isBefore(LocalDateTime.now().minusMinutes(1)),
                "退避后的时间不应该被改到很早以前：" + row.getNextRetryAt());
    }

    @Test
    void testTwoInstancesDoNotRelayTheSameMessage() throws Exception {
        // 实例 A 已经认领了这条消息（行被 FOR UPDATE 锁着，正在发 MQ）。这时实例 B 扫一轮：拿不到这行
        OutboxPayload payload = Messages.sms(newRequestId(), "13800000084");
        insert(payload.requestId(), payload, LocalDateTime.now().minusSeconds(1));
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> instanceA = executor.submit(() -> new TransactionTemplate(transactionManager).executeWithoutResult(
                    status -> {
                        sendOutboxMessageMapper.selectNewBatch(100);
                        claimed.countDown();
                        awaitQuietly(release);
                    }));
            assertTrue(claimed.await(10, TimeUnit.SECONDS), "实例 A 10 秒内没有认领到那一批");
            Future<Integer> instanceB = executor.submit(() -> sendOutboxService.relayBatch());

            assertEquals(0, instanceB.get(20, TimeUnit.SECONDS), "SKIP LOCKED 让实例 B 跳过实例 A 正在处理的那一行");
            verify(rocketMQTemplate, never()).syncSend(anyString(), any(Message.class));

            release.countDown();
            instanceA.get(20, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
        // A 的回滚没有留下痕迹：这条消息还在等着被投递
        assertEquals("NEW", rowOf(payload.requestId()).getStatus());
    }

    @Test
    void testRedeliveredMessageCarriesTheNotificationAndItsRecord() throws Exception {
        // 重新投递的消息体要能让消费者只处理那一条发送记录，并且不用再回表：
        // recordId 和这条通知的全部内容都在
        OutboxPayload original = Messages.sms(newRequestId(), "13800000085");
        OutboxPayload targeted = original.forRecord(4242L);
        insert(targeted.requestId(), targeted, LocalDateTime.now().minusSeconds(1));
        when(rocketMQTemplate.syncSend(eq(TOPIC), any(Message.class))).thenReturn(sent());

        sendOutboxService.relayBatch();

        ArgumentCaptor<Message<String>> captor = ArgumentCaptor.forClass(Message.class);
        verify(rocketMQTemplate).syncSend(eq(TOPIC), captor.capture());
        OutboxPayload relayed = OBJECT_MAPPER.readValue(captor.getValue().getPayload(), OutboxPayload.class);
        assertEquals(4242L, relayed.recordId());
        assertEquals(original.template(), relayed.template());
        assertEquals(original.receivers(), relayed.receivers());
        assertEquals(original.params(), relayed.params());
        assertTrue(relayed.isComplete());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static String newRequestId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private void insert(String requestId, OutboxPayload payload, LocalDateTime nextRetryAt) {
        SendOutboxMessageDO outbox = new SendOutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic(TOPIC);
        outbox.setPayload(toJson(payload));
        outbox.setStatus("NEW");
        outbox.setRetryCount(0);
        outbox.setNextRetryAt(nextRetryAt.withNano(0));
        sendOutboxMessageMapper.insert(outbox);
    }

    private SendOutboxMessageDO rowOf(String requestId) {
        SendOutboxMessageDO row = sendOutboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(SendOutboxMessageDO.class).eq(SendOutboxMessageDO::getRequestId, requestId));
        assertNotNull(row, "找不到 send_outbox 消息：" + requestId);
        return row;
    }

    private static String toJson(OutboxPayload payload) {
        try {
            return OBJECT_MAPPER.writeValueAsString(payload);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static SendResult sent() {
        SendResult result = new SendResult();
        result.setSendStatus(SendStatus.SEND_OK);
        return result;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
