package com.reliable.notify.e2e.record;

import com.reliable.notify.common.vo.SendRecordLogRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.e2e.ComposeTestBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 对应方案第 2 周的验收：同一条消息投递两次只发一次。
 *
 * 这里用真实的 RocketMQ 制造重复投递：打开故障注入点 AFTER_SEND_BEFORE_MARK，
 * 转发器每一轮都是「MQ 已经发成功、还没来得及把 outbox 改成 SENT 就崩溃」。事务回滚，这一行一直是 NEW，
 * 于是每一轮（100 毫秒）都会被重新投递一遍，发送服务会反复收到同一条消息
 *
 * 前提：outbox 里没有别的待投递（NEW）的消息。转发器发完一条就抛异常，这一轮里排在后面的消息都不会被投递；
 * 要是有别的消息排在前面，它每一轮都挡在那里，本用例的消息永远轮不到。所以预热之前先检查一遍，见 checkPreconditions
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class IdempotencyComposeTest extends ComposeTestBase {

    @Override
    protected Map<String, String> apiOverrides() {
        // 接入服务带着这个故障注入点跑：转发器每一轮都在「MQ 已发成功、还没标 SENT」的时候抛异常
        return Map.of("notify.fault.after-send-before-mark", "true");
    }

    @Override
    protected void checkPreconditions() {
        long pending = db.countOutbox("NEW");
        assertEquals(0L, pending, "outbox 里还有 " + pending + " 条待投递的消息。这个测试类的转发器每一轮都回滚，"
                + "它们会一直挡在本用例的消息前面。先启动一次接入服务把它们发完（确认是测试数据的话直接清掉也行）再跑");
    }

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

        // outbox 仍然是 NEW：转发器每一轮都回滚了，所以这条消息被反复投递给了发送服务
        assertEquals("NEW", outboxStatus(requestId));
        // 重复投递的证据在发送服务的日志里：发出去之后的每一次重复投递，发送服务都发现记录已经是 SUCCESS 而跳过，并留下这一行。
        // 单体时是数消费入口被调了几次（要求至少 2 次：第一次发出去，之后至少又来一次）；现在进程是另起的，插不了桩，
        // 改成数「因为已经成功而跳过」的行数，至少 1 行就等价于至少投递了 2 次
        long skipped = countSenderLog(
                Pattern.compile("本次不再发送。requestId: " + requestId + "，"));
        assertTrue(skipped >= 1, "同一条消息应该被重复投递（发出去之后至少又投递了 1 次），实际跳过了 " + skipped + " 次");

        // 3. 但邮件只发了一封：渠道只被调用了一次，后面的重复投递全被状态机挡掉了
        assertEquals(1, mailpitCountTo(receiver), "Mailpit 里收到的邮件数");
        SendRecordTraceRespVO record = record(requestId, receiver);
        assertEquals(1, record.getAttempts());
        assertEquals(List.of("PENDING", "SENDING", "SUCCESS"),
                record.getLogs().stream().map(SendRecordLogRespVO::getToStatus).toList());

        // 4. 对账：一条通知、一条 SUCCESS 的记录、接收人只收到 1 封
        assertReconciled();
    }
}
