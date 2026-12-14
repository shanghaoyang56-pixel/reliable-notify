package com.reliable.notify.e2e.outbox;

import com.reliable.notify.e2e.ComposeTestBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "compose", matches = "true")
class BacklogComposeTest extends ComposeTestBase {
    @Override
    protected Map<String, String> apiOverrides() {
        return Map.of("notify.guard.high", "5", "notify.guard.low", "1");
    }

    @Test
    void shedAndRecover() throws Exception {
        String key = "overload-" + UUID.randomUUID();
        Map<String, Object> body = Map.of("bizKey", key, "templateCode", EMAIL_TEMPLATE,
                "receivers", List.of(uniqueReceiver("recover")), "params", PARAMS);
        runDockerCompose("stop", "rocketmq-broker");
        try {
            for (int i = 0; i < 5; i++) postSend("pressure");
            await(() -> {
                var response = postSendUnchecked(api(), Map.of("bizKey", UUID.randomUUID().toString(),
                        "templateCode", EMAIL_TEMPLATE, "receivers", List.of(uniqueReceiver("probe")), "params", PARAMS));
                if (response.getStatusCode().value() == 429) return true;
                assertEquals(200, response.getStatusCode().value());
                requestIds.add(response.getBody().getData().getRequestId());
                return false;
            }, Duration.ofSeconds(20), () -> "没有触发过载保护");
            var refused = postSendUnchecked(api(), body);
            assertEquals(429, refused.getStatusCode().value());
            assertEquals("5", refused.getHeaders().getFirst("Retry-After"));
            assertEquals(0L, db.countRequestsByBizKey(key));
            String urgent = "URGENT_" + UUID.randomUUID();
            db.createUrgentEmail(urgent);
            try {
                postSend("urgent", urgent, List.of(uniqueReceiver("urgent")), PARAMS);
            } finally {
                db.deleteUrgentEmail(urgent);
            }
            assertEquals(429, postSendUnchecked(api(), body).getStatusCode().value());
        } finally {
            runDockerCompose("start", "rocketmq-broker");
        }
        awaitAllSent(Duration.ofSeconds(150));
        awaitAllTerminal(Duration.ofSeconds(120));
        await(() -> {
            var response = postSendUnchecked(api(), body);
            if (response.getStatusCode().value() == 429) return false;
            assertEquals(200, response.getStatusCode().value());
            requestIds.add(response.getBody().getData().getRequestId());
            return true;
        }, Duration.ofSeconds(60), () -> "积压消退后仍在拒绝");
        awaitAllTerminal(Duration.ofSeconds(60));
        assertEquals(1L, db.countRequestsByBizKey(key));
        assertReconciled();
    }
}
