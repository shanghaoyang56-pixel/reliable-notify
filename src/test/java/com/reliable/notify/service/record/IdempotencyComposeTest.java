package com.reliable.notify.service.record;

import com.fasterxml.jackson.databind.JsonNode;
import com.reliable.notify.controller.vo.SendRecordLogRespVO;
import com.reliable.notify.controller.vo.SendRecordTraceRespVO;
import com.reliable.notify.service.outbox.ComposeTestBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 对应方案第 2 周的验收：同一条消息投递两次只发一次。
 *
 * 这里用真实的 RocketMQ 制造重复投递：打开故障注入点 AFTER_SEND_BEFORE_MARK，
 * 转发器每一轮都是「MQ 已经发成功、还没来得及把 outbox 改成 SENT 就崩溃」。事务回滚，这一行一直是 NEW，
 * 于是每 500ms 都会被重新投递一遍，消费者会反复收到同一条消息
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "notify.fault.after-send-before-mark=true")
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class IdempotencyComposeTest extends ComposeTestBase {

    /**
     * 盯住消费入口，数一数同一条消息到底被投递了几次
     */
    @MockitoSpyBean
    private SendRecordService sendRecordService;

    @Value("${MAILPIT_HTTP_PORT:8025}")
    private int mailpitPort;

    @Test
    void testDuplicateDeliverySendsOnlyOnce() throws Exception {
        // 每次用不同的收件人，这样到 Mailpit 里数邮件时不会被别的用例干扰
        String receiver = "idempotency-" + UUID.randomUUID().toString().substring(0, 8) + "@example.com";
        String requestId = postSend("compose-idempotency", EMAIL_TEMPLATE, List.of(receiver), PARAMS);

        // 1. 发送记录最终是 SUCCESS
        await(() -> record(requestId, receiver) != null
                        && "SUCCESS".equals(record(requestId, receiver).getStatus()),
                Duration.ofSeconds(30),
                () -> "发送记录没有变成 SUCCESS：" + record(requestId, receiver));
        // 2. 再观察几秒，让转发器多重复投递几次
        Thread.sleep(5000);

        // outbox 仍然是 NEW：转发器每一轮都回滚了，所以这条消息被反复投递给了消费者
        assertEquals("NEW", outboxStatus(requestId));
        long consumed = consumeCount();
        assertTrue(consumed >= 2, "同一条消息应该被重复投递，实际只被消费了 " + consumed + " 次");

        // 3. 但邮件只发了一封：渠道只被调用了一次，后面的重复投递全被状态机挡掉了
        assertEquals(1, mailpitCountTo(receiver), "Mailpit 里收到的邮件数");
        SendRecordTraceRespVO record = record(requestId, receiver);
        assertEquals(1, record.getAttempts());
        assertEquals(List.of("PENDING", "SENDING", "SUCCESS"),
                record.getLogs().stream().map(SendRecordLogRespVO::getToStatus).toList());
    }

    private long consumeCount() {
        return Mockito.mockingDetails(sendRecordService).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("consume"))
                .count();
    }

    /**
     * 到 Mailpit 里数发给这个收件人的邮件有几封
     */
    private int mailpitCountTo(String receiver) {
        JsonNode root = RestClient.create("http://localhost:" + mailpitPort).get()
                .uri(uriBuilder -> uriBuilder.path("/api/v1/search")
                        .queryParam("query", "to:" + receiver).build())
                .retrieve()
                .body(JsonNode.class);
        return root.path("messages_count").asInt();
    }
}
