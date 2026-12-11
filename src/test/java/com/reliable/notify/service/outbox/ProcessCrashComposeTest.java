package com.reliable.notify.service.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClientException;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 故障场景：写库之后、转发器投递之前，进程被杀。
 *
 * 对应方案里的验收：在事务提交后、转发器运行前杀掉进程，重启后转发器把 NEW 消息补发出去，不丢
 *
 * 这里是真的杀进程。另起一个应用子进程，打开故障注入开关 notify.fault.halt-after-tx-commit：
 * 事务一提交，进程就直接退出，相当于 kill -9。同时关掉它的转发器。测试里的这个实例也关掉了转发器，
 * 所以整个过程中没有任何实例投递过这些消息，直到最后不带故障注入开关、把转发器打开再启动一次
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "notify.outbox.enabled=false")
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class ProcessCrashComposeTest extends ComposeTestBase {

    @Test
    void testCommittedMessagesSurviveCrashBeforeRelay() throws Exception {
        // 1. 连续三次「写完库就崩溃」，库里应该留下 3 条待投递的消息
        int crashTimes = 3;
        for (int i = 1; i <= crashTimes; i++) {
            String receiver = uniqueReceiver("crash");
            String bizKey = "compose-crash-" + i + ":" + UUID.randomUUID();

            try (ChildApp app = startChildApp(Map.of(
                    "notify.fault.halt-after-tx-commit", "true",
                    "notify.outbox.enabled", "false"))) {
                // 提交通知。事务提交之后进程立刻退出，这次请求等不到响应
                Map<String, Object> body = Map.of("bizKey", bizKey, "templateCode", EMAIL_TEMPLATE,
                        "receivers", List.of(receiver), "params", PARAMS);
                assertThrows(RestClientException.class, () -> app.restClient().post().uri("/notify/send")
                        .contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toBodilessEntity(),
                        "进程在返回响应之前就退出了，调用方应该收到连接错误");

                // 进程确实退出了，退出码是故障注入用的那个
                assertEquals(Optional.of(70), app.awaitExit(Duration.ofSeconds(30)), "进程应该在事务提交之后立刻退出");
            }

            // 2. 数据已经落库（事务提交了），只是还没投递
            NotifyRequestDO request = notifyRequestMapper.selectOne(
                    Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getBizKey, bizKey));
            assertNotNull(request, "事务已经提交，通知请求应该还在库里");
            requestIds.add(request.getRequestId());
            assertEquals("NEW", outboxStatus(request.getRequestId()), "没有人投递过，outbox 消息应该是 NEW");
            assertEquals(0L, sendRecordMapper.selectCount(
                            Wrappers.lambdaQuery(SendRecordDO.class).eq(SendRecordDO::getRequestId, request.getRequestId())),
                    "进程在消费者处理之前就退出了，不应该有发送记录");
        }
        assertEquals(crashTimes, countOutbox("NEW"));

        // 3. 不带故障注入开关、把转发器打开再启动一次：转发器把积压的消息全部补发出去，消费者发送成功
        try (ChildApp ignored = startChildApp(Map.of())) {
            awaitAllSent(Duration.ofSeconds(60));
            awaitAllTerminal(Duration.ofSeconds(60));
        }

        // 4. 一条都没丢，也没有因为重启而重复发送
        assertReconciled();
    }
}
