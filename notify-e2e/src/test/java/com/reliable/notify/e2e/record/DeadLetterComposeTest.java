package com.reliable.notify.e2e.record;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordLogRespVO;
import com.reliable.notify.common.vo.SendRecordRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.cluster.ServiceType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 对应方案第 2 周的验收：mock 短信 100% 失败时消息进死信。
 * 再往后多走一步：渠道恢复后人工补偿，记录最终变成 SUCCESS
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class DeadLetterComposeTest extends ComposeTestBase {

    @Test
    void testRetryExhaustedGoesToDeadLetterAndManualRetrySucceeds() throws Exception {
        // 1. 把 mock 短信的失败率调到 100%，模拟渠道持续故障
        setMockSmsConfig(50, 1.0, MockSmsFailKind.RETRYABLE);
        String phone = "139" + String.format("%08d", ThreadLocalRandom.current().nextInt(100000000));
        String requestId = postSend("compose-dlq", SMS_TEMPLATE, List.of(phone), PARAMS);

        // 2. RocketMQ 按 2 秒、5 秒、10 秒重试。全部失败后消息进入死信队列，
        //    死信消费者把还没到终态的发送记录标成 DEAD
        await(() -> record(requestId, phone) != null && "DEAD".equals(record(requestId, phone).getStatus()),
                Duration.ofSeconds(90),
                () -> "记录没有变成 DEAD：" + record(requestId, phone));
        SendRecordTraceRespVO dead = record(requestId, phone);
        System.out.println("[dlq] 进死信时的状态变更历史：" + dead.getLogs().stream()
                .map(log -> log.getToStatus() + "(" + log.getDetail() + ")").toList());
        assertTrue(dead.getFailReason().contains("死信"), dead.getFailReason());
        // 第一次 + 3 次重试，一共调用了 4 次渠道
        assertEquals(4, dead.getAttempts());

        // 3. 渠道恢复，人工补偿：记录从 DEAD 回到 PENDING，并重新写入 outbox
        setMockSmsConfig(50, 0.0, MockSmsFailKind.RETRYABLE);
        ResponseEntity<CommonResult<SendRecordRespVO>> retry = exchange(
                cluster.require(ServiceType.SENDER), HttpMethod.POST, "/admin/records/" + dead.getId() + "/retry", null,
                new ParameterizedTypeReference<CommonResult<SendRecordRespVO>>() {
                });
        assertEquals(200, retry.getStatusCode().value(), "补偿接口应该成功：" + retry.getBody());
        assertEquals("PENDING", retry.getBody().getData().getStatus());

        // 4. 补偿消息走 outbox → MQ → 消费者，这次渠道是好的，发送成功
        await(() -> record(requestId, phone) != null && "SUCCESS".equals(record(requestId, phone).getStatus()),
                Duration.ofSeconds(30),
                () -> "补偿后记录没有变成 SUCCESS：" + record(requestId, phone));
        SendRecordTraceRespVO success = record(requestId, phone);
        assertEquals(5, success.getAttempts());
        List<SendRecordLogRespVO> logs = success.getLogs();
        // 最后一步是 SENDING → SUCCESS；中间有人工补偿留下的 DEAD → PENDING
        assertEquals("SUCCESS", logs.get(logs.size() - 1).getToStatus());
        assertTrue(logs.stream().anyMatch(log -> "DEAD".equals(log.getFromStatus())
                && "PENDING".equals(log.getToStatus()) && log.getDetail().contains("人工补偿")));

        // 5. 链路里能看到两条投递消息：接入服务在提交时写的原始消息，和发送服务在补偿时写的、只针对这一条记录的消息。
        //    单体时它们在同一张表里；拆分后发送服务只能写自己的本地消息表 send_outbox，所以链路里分成两组展示
        NotifyTraceRespVO trace = getTrace(requestId);
        List<OutboxTraceRespVO> outbox = trace.getOutbox();
        List<OutboxTraceRespVO> sendOutbox = trace.getSendOutbox();
        assertEquals(1, outbox.size(), "提交时写的那一条");
        assertEquals("SENT", outbox.get(0).getStatus());
        assertEquals(1, sendOutbox.size(), "人工补偿时写的那一条");
        assertEquals("SENT", sendOutbox.get(0).getStatus());
        assertTrue(sendOutbox.get(0).getPayload().contains("\"recordId\":" + dead.getId()));

        // 6. 对账：一条通知、一条 SUCCESS 的记录。前面失败的那几次没有真正发到用户手上，这个手机号只收到 1 条
        assertReconciled();
    }

    @AfterEach
    void restoreMockSmsConfig() throws Exception {
        // 即使中途断言失败，也要把失败率恢复成 0，不影响后面的用例
        setMockSmsConfig(50, 0.0, MockSmsFailKind.RETRYABLE);
    }
}
