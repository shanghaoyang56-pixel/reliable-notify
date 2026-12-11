package com.reliable.notify.service.outbox;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 故障场景：MQ 宕机。
 *
 * 对应方案里的验收：docker compose 停掉 Broker，持续发送一段时间后再启动，
 * 期望接口照常返回，Broker 恢复后积压的 outbox 全部发出
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class BrokerOutageComposeTest extends ComposeTestBase {

    @Test
    void testOutboxSurvivesBrokerOutage() throws Exception {
        // 1. 停掉 Broker，模拟 MQ 宕机
        runDockerCompose("stop", "rocketmq-broker");

        try {
            // 2. 宕机期间接口照常受理：接口只写库、不碰 MQ，所以不会被拖慢
            long begin = System.currentTimeMillis();
            for (int i = 0; i < 20; i++) {
                postSend("compose-outage");
            }
            long costMs = System.currentTimeMillis() - begin;
            assertTrue(costMs < 10_000, "MQ 宕机不应该拖慢接口，实际 20 条耗时 " + costMs + " ms");

            // 消息一条都没丢，全部留在 outbox 里等 Broker 恢复
            assertEquals(20, countOutbox("NEW"));
        } finally {
            // 3. 无论断言是否通过，都把 Broker 恢复，避免把环境留在坏掉的状态
            runDockerCompose("start", "rocketmq-broker");
        }

        // 4. 转发器自动把积压的 20 条补发出去，不需要人工干预
        awaitAllSent(Duration.ofSeconds(120));
        awaitAllTerminal(Duration.ofSeconds(120));

        // 5. 对账：20 条一条没丢，都发送成功，每个接收人只收到 1 封
        assertReconciled();
    }
}
