package com.reliable.notify.service.record;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.controller.vo.NotifyTraceRespVO;
import com.reliable.notify.controller.vo.SendRecordTraceRespVO;
import com.reliable.notify.service.outbox.ComposeTestBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 完整链路上的渠道限流。对应方案第 3 周的验收：拿不到令牌的消息不被当成失败，
 * 推迟之后照样发出去，不会因为「一直排不上」被送进死信队列
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class RateLimitComposeTest extends ComposeTestBase {

    /**
     * 短信限流调成的值：每秒 5 条
     */
    private static final long SMS_RATE = 5;
    private static final long RATE_INTERVAL_MS = 1000;

    @Test
    void testRateLimitedMessagesAreDeferredThenDelivered() throws Exception {
        // 1. 短信限流调到 5 条 / 秒
        setRateLimit(true, SMS_RATE);
        try {
            // 2. 一次性提交 30 条短信。接收人各不相同，避开频次去重的干扰
            int count = 30;
            List<String> phones = new ArrayList<>();
            List<String> requestIds = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                String phone = "137" + String.format("%08d", ThreadLocalRandom.current().nextInt(100000000));
                phones.add(phone);
                requestIds.add(postSend("compose-ratelimit", SMS_TEMPLATE, List.of(phone), PARAMS));
            }

            // 3. 全部最终发送成功：没有一条因为拿不到令牌而被标成失败或者死信
            await(() -> requestIds.stream().allMatch(requestId -> isSuccess(requestId)),
                    Duration.ofSeconds(90), () -> "有消息在 90 秒内没有发出去，状态：" + describe(requestIds));

            // 4. 限流确实起过作用：至少有一条记录被推迟过。
            //    被推迟的记录最后只调用了一次渠道（attempts = 1），说明「推迟」没有被算成一次失败的尝试
            int deferred = 0;
            for (String requestId : requestIds) {
                SendRecordTraceRespVO record = firstRecord(requestId);
                assertEquals("SUCCESS", record.getStatus());
                assertEquals(1, record.getAttempts(), "记录 " + record.getId() + " 应该只调用过一次渠道");
                if (record.getLogs().stream().anyMatch(log -> log.getDetail().contains("渠道限流"))) {
                    deferred++;
                }
            }
            assertTrue(deferred > 0, "30 条短信挤在 5 条 / 秒的限额下，应该有消息被推迟过，实际 0 条");
            System.out.println("[ratelimit] 30 条短信，限流 5 条 / 秒，其中 " + deferred + " 条被推迟后发出");

            // 5. 对账：被推迟过的记录每条也只发了 1 次
            assertReconciled();
        } finally {
            // 不管断言过不过，都把限流恢复成 application.yml 里的值
            setRateLimit(true, 20);
        }
    }

    @AfterEach
    void restoreRateLimit() {
        setRateLimit(true, 20);
    }

    /**
     * 修改渠道限流配置：只改短信的速率，邮件保持 50 条 / 秒
     */
    private void setRateLimit(boolean enabled, long smsRate) {
        Map<String, Object> body = new HashMap<>();
        body.put("enabled", enabled);
        body.put("rules", Map.of(
                "EMAIL", Map.of("rate", 50, "intervalMs", RATE_INTERVAL_MS),
                "SMS", Map.of("rate", smsRate, "intervalMs", RATE_INTERVAL_MS)));
        ResponseEntity<CommonResult<Map>> response = restTemplate.exchange(
                "/admin/rate-limit/config", HttpMethod.PUT, new HttpEntity<>(body),
                new ParameterizedTypeReference<CommonResult<Map>>() {
                });
        assertEquals(HttpStatus.OK, response.getStatusCode(), "修改渠道限流配置失败：" + response.getBody());
    }

    private boolean isSuccess(String requestId) {
        SendRecordTraceRespVO record = firstRecord(requestId);
        return record != null && "SUCCESS".equals(record.getStatus());
    }

    /**
     * @return 这条通知的第一条发送记录；消费者还没处理到时返回 null
     */
    private SendRecordTraceRespVO firstRecord(String requestId) {
        NotifyTraceRespVO trace = getTrace(requestId);
        return trace.getRecords().isEmpty() ? null : trace.getRecords().get(0);
    }

    private String describe(List<String> requestIds) {
        Map<String, Integer> statuses = new HashMap<>();
        for (String requestId : requestIds) {
            SendRecordTraceRespVO record = firstRecord(requestId);
            String key = record == null ? "还没有发送记录" : record.getStatus()
                    + (record.getFailReason() == null || record.getFailReason().isEmpty() ? "" : "（" + record.getFailReason() + "）");
            statuses.merge(key, 1, Integer::sum);
        }
        // 形如 {SUCCESS=25, PENDING（渠道限流…）=5}
        return statuses.toString();
    }
}
