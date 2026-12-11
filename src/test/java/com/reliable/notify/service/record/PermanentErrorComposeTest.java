package com.reliable.notify.service.record;

import com.reliable.notify.controller.vo.NotifyTraceRespVO;
import com.reliable.notify.controller.vo.SendRecordLogRespVO;
import com.reliable.notify.controller.vo.SendRecordTraceRespVO;
import com.reliable.notify.service.outbox.ComposeTestBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 故障场景：永久错误。
 *
 * 对应方案里的验收：发送到非法邮箱地址，不重试，直接 FAILED，记录原因。
 *
 * SendRecordConsumeTest 里验证过同样的规则，但那个用例把邮件发送器换成了 Mock。
 * 这里走的是真实链路：接口 → outbox → RocketMQ → 消费者 → 邮件渠道
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class PermanentErrorComposeTest extends ComposeTestBase {

    private static final String RECEIVER = "not-an-email";

    @Test
    void testInvalidAddressIsFailedWithoutRetry() throws Exception {
        String requestId = postSend("compose-permanent", EMAIL_TEMPLATE, List.of(RECEIVER), PARAMS);

        // 1. 直接标成 FAILED，原因写明是地址不合法
        await(() -> "FAILED".equals(status(requestId)), Duration.ofSeconds(30),
                () -> "非法地址应该直接 FAILED，实际：" + record(requestId, RECEIVER));
        SendRecordTraceRespVO record = record(requestId, RECEIVER);
        assertTrue(record.getFailReason().contains("邮箱地址不合法"), record.getFailReason());
        assertEquals(1, record.getAttempts());

        // 2. 不重试：再观察 6 秒（比一次重试间隔 2 秒长），状态和尝试次数都不变
        Thread.sleep(6000);
        NotifyTraceRespVO trace = getTrace(requestId);
        record = trace.getRecords().get(0);
        assertEquals("FAILED", record.getStatus());
        assertEquals(1, record.getAttempts(), "永久错误不应该重试");
        assertEquals(List.of("PENDING", "SENDING", "FAILED"),
                record.getLogs().stream().map(SendRecordLogRespVO::getToStatus).toList());

        // 3. 渠道一次都没有被调用成功
        assertReconciled();
    }

    private String status(String requestId) {
        SendRecordTraceRespVO record = record(requestId, RECEIVER);
        return record != null ? record.getStatus() : null;
    }
}
