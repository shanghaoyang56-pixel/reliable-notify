package com.reliable.notify.e2e.record;

import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.cluster.ServiceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.time.Duration;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "compose", matches = "true")
class ReceiptCrashComposeTest extends ComposeTestBase {
    @Test
    void reconcileAfterSenderCrash() throws Exception {
        String phone = "139" + java.util.concurrent.ThreadLocalRandom.current().nextInt(10000000, 99999999);
        var sender = cluster.require(ServiceType.SENDER);
        setMockSmsConfig(5000, 0, MockSmsFailKind.RETRYABLE);
        String id = postSend("receipt-crash", SMS_TEMPLATE, List.of(phone), PARAMS);
        await(() -> db.sendingWithContent(id), Duration.ofSeconds(45), () -> "短信未进入发送阶段");
        db.interruptBeforeWriteback(id, sender::kill);
        assertTrue(sender.hasExited());
        assertTrue(db.sendingWithContent(id));
        var restarted = cluster.ensure(ServiceType.SENDER);
        awaitConsumerStarted(restarted);
        await(() -> db.successfulSmsRequests(List.of(id)) == 1, Duration.ofSeconds(100), () -> "未按回执补记成功");
        assertEquals(1, db.receipts(id));
        assertEquals(0, mockSmsCounts().getOrDefault(phone, 0));
        assertTrue(record(id, phone).getLogs().stream().anyMatch(log -> log.getDetail().contains("回执")));
    }
}
