package com.reliable.notify.scheduler.framework.config;

import com.reliable.notify.test.cluster.SentinelTestWindow;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.scheduler.service.internal.NotifyApiGateway;
import com.reliable.notify.scheduler.service.internal.UpstreamCircuitOpenException;
import com.reliable.notify.scheduler.service.internal.UpstreamUnavailableException;
import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.test.cluster.UnreliableApiServer;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 定时服务调接入服务时的熔断：真的 Feign 客户端、真的 Sentinel，对面换成一个能切换行为的假接入服务
 * （{@link UnreliableApiServer}），所以每一种故障都是确定性的，不靠碰运气。
 *
 * 验证的是四件事：
 * 1. 接入服务卡死时，调用在超时之后失败，不会一直等下去（超时是 Feign 配的，这里调成 300 毫秒）
 * 2. 连续失败达到阈值后熔断器打开：之后的调用瞬间返回，而且请求根本没有发出去
 * 3. 过了试探间隔，接入服务恢复了，下一次调用成功，熔断器合上
 * 4. 业务错误（409 业务键重复）不计入熔断统计：连续多少次都不会把接入服务熔断掉
 *
 * 熔断规则在这个测试里把试探间隔从 30 秒调短到 2 秒，其余和线上一样。真的停掉一个接入服务进程、走 Nacos 的用例
 * 在 notify-e2e 的 ApiOutageRemindComposeTest 里
 */
@Tag("mysql")
@SpringBootTest(properties = {
        // 超时调短：卡死的用例不用每次都等 5 秒
        "spring.cloud.openfeign.client.config.default.connect-timeout=500",
        "spring.cloud.openfeign.client.config.default.read-timeout=300"
})
class NotifyApiCircuitBreakerTest extends IntegrationTestBase {

    /**
     * 测试用的试探间隔（秒）
     */
    private static final int SHORT_TIME_WINDOW = 2;

    private static final NotifySendReqVO ANY_REQUEST = new NotifySendReqVO();

    /**
     * 测试进程里没有 Nacos，用一个写死的实例地址告诉负载均衡器「接入服务」在哪：就是这个假服务
     */
    private static final UnreliableApiServer api = startApi();

    @Resource
    private NotifyApiGateway notifyApi;

    private static UnreliableApiServer startApi() {
        try {
            return UnreliableApiServer.start();
        } catch (Exception ex) {
            throw new IllegalStateException("假接入服务启动失败", ex);
        }
    }

    @DynamicPropertySource
    static void apiAddress(DynamicPropertyRegistry registry) {
        registry.add("spring.cloud.discovery.client.simple.instances.notify-api[0].uri", api::baseUrl);
    }

    @AfterAll
    static void stopApi() {
        api.close();
    }

    @BeforeEach
    void loadTestRules() throws InterruptedException {
        SentinelTestWindow.awaitRoom(NotifyApiCircuitBreakerRules.STAT_INTERVAL_MS, 5000);
        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        // 重新加载规则会把熔断器的状态清零，每个用例都从「闭合」开始
        DegradeRuleManager.loadRules(List.of(
                NotifyApiCircuitBreakerRules.rule(NotifyApiGateway.TEMPLATES_RESOURCE, SHORT_TIME_WINDOW),
                NotifyApiCircuitBreakerRules.rule(NotifyApiGateway.SEND_RESOURCE, SHORT_TIME_WINDOW)));
    }

    @AfterEach
    void restoreRules() {
        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        DegradeRuleManager.loadRules(List.of(
                NotifyApiCircuitBreakerRules.rule(NotifyApiGateway.TEMPLATES_RESOURCE),
                NotifyApiCircuitBreakerRules.rule(NotifyApiGateway.SEND_RESOURCE)));
    }

    // ====================================
    // 超时
    // ====================================

    @Test
    void testCallToAHungApiFailsAtTheTimeoutInsteadOfWaitingForever() {
        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        assertEquals("req-from-unreliable-api", notifyApi.send(ANY_REQUEST), "假服务正常时，调用是通的");

        api.behave(UnreliableApiServer.Behaviour.HANG);
        long started = System.nanoTime();

        UpstreamUnavailableException ex = assertThrows(UpstreamUnavailableException.class,
                () -> notifyApi.send(ANY_REQUEST));

        long elapsedMs = Duration.ofNanos(System.nanoTime() - started).toMillis();
        assertTrue(elapsedMs >= 250, "卡住的调用要等到读超时才失败，应该在 300 毫秒上下，实际 " + elapsedMs + " 毫秒");
        assertTrue(elapsedMs < 3000, "但也不能一直等下去，实际 " + elapsedMs + " 毫秒");
        assertTrue(ex.getMessage().contains("提交通知"), ex.getMessage());
    }

    // ====================================
    // 熔断
    // ====================================

    @Test
    void testBreakerOpensAfterEnoughFailuresAndStopsSendingRequests() {
        api.behave(UnreliableApiServer.Behaviour.HANG);
        int requestsBefore = api.requests();

        // 阈值是 30 秒内失败 5 次。前 5 次都是实打实发出去、等到超时才失败的
        long started = System.nanoTime();
        for (int i = 1; i <= NotifyApiCircuitBreakerRules.FAILURE_COUNT; i++) {
            assertThrows(UpstreamUnavailableException.class, () -> notifyApi.send(ANY_REQUEST), "第 " + i + " 次调用");
        }
        long fiveTimeoutsMs = Duration.ofNanos(System.nanoTime() - started).toMillis();
        assertEquals(requestsBefore + NotifyApiCircuitBreakerRules.FAILURE_COUNT, api.requests(), "这 5 次都发到了接入服务");
        assertTrue(fiveTimeoutsMs >= 5 * 250L, "5 次都等到了超时，实际一共 " + fiveTimeoutsMs + " 毫秒");

        // 第 6 次：熔断器已经打开。瞬间返回，而且请求没有发出去
        started = System.nanoTime();
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.send(ANY_REQUEST));
        long blockedMs = Duration.ofNanos(System.nanoTime() - started).toMillis();
        assertTrue(blockedMs < 200, "熔断器打开之后的调用不该再去等超时，实际 " + blockedMs + " 毫秒");
        assertEquals(requestsBefore + NotifyApiCircuitBreakerRules.FAILURE_COUNT, api.requests(),
                "被熔断器挡下来的调用没有发到接入服务");

        // 接下来还是打开的：试探间隔没到
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.send(ANY_REQUEST));
        assertEquals(requestsBefore + NotifyApiCircuitBreakerRules.FAILURE_COUNT, api.requests());
    }

    @Test
    void testBreakerClosesAgainOnceTheApiRecovers() throws InterruptedException {
        openTheBreaker();

        // 接入服务恢复了。试探间隔没到之前熔断器仍然是打开的，不给它添乱
        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.send(ANY_REQUEST));

        // 过了试探间隔，放一个请求过去：成功，熔断器合上，后面的调用照常
        Thread.sleep((SHORT_TIME_WINDOW + 1) * 1000L);
        int requestsBefore = api.requests();
        assertEquals("req-from-unreliable-api", notifyApi.send(ANY_REQUEST), "试探的那一次调用成功");
        assertEquals(requestsBefore + 1, api.requests());
        assertEquals("req-from-unreliable-api", notifyApi.send(ANY_REQUEST));
        assertEquals(requestsBefore + 2, api.requests(), "熔断器合上之后，每次调用都真的发出去");
    }

    @Test
    void testBreakerOpensAgainIfTheApiIsStillDownWhenProbed() throws InterruptedException {
        openTheBreaker();
        int requestsBefore = api.requests();

        // 过了试探间隔，放一个请求过去，接入服务还是卡死的：这一次要等到超时才知道，然后熔断器重新打开
        Thread.sleep((SHORT_TIME_WINDOW + 1) * 1000L);
        assertThrows(UpstreamUnavailableException.class, () -> notifyApi.send(ANY_REQUEST));
        assertEquals(requestsBefore + 1, api.requests(), "试探的那一次是真的发出去了");
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.send(ANY_REQUEST));
        assertEquals(requestsBefore + 1, api.requests(), "试探失败之后重新打开，后面的调用又被挡下来");
    }

    // ====================================
    // 业务错误不计入
    // ====================================

    @Test
    void testBusinessErrorsDoNotTripTheBreaker() {
        // 一轮重新扫描里「已经提醒过」的 409 可能占大多数。它们是接入服务正常工作的表现，不能当成故障
        api.behave(UnreliableApiServer.Behaviour.BUSINESS_ERROR);
        int requestsBefore = api.requests();
        int moreThanTheThreshold = NotifyApiCircuitBreakerRules.FAILURE_COUNT * 3;
        for (int i = 1; i <= moreThanTheThreshold; i++) {
            ServiceException ex = assertThrows(ServiceException.class, () -> notifyApi.send(ANY_REQUEST), "第 " + i + " 次");
            assertEquals(ErrorCode.BIZ_KEY_DUPLICATE.getCode(), ex.getCode(), "业务错误原样交给调用方按业务码处理");
        }

        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        assertEquals("req-from-unreliable-api", notifyApi.send(ANY_REQUEST),
                "连续这么多业务错误之后熔断器也没有打开：下一次调用照常发出去并成功");
        assertEquals(requestsBefore + moreThanTheThreshold + 1, api.requests());
    }

    @Test
    void testTemplatesAreProtectedByTheirOwnBreaker() {
        api.behave(UnreliableApiServer.Behaviour.HANG);
        for (int i = 1; i <= NotifyApiCircuitBreakerRules.FAILURE_COUNT; i++) {
            assertThrows(UpstreamUnavailableException.class, () -> notifyApi.templates(List.of("T_SMS")));
        }
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.templates(List.of("T_SMS")));
        int requestsWhenBlocked = api.requests();

        // 两个熔断器各管各的：取模板被熔断了，提交通知没有失败过，照样可以发
        api.behave(UnreliableApiServer.Behaviour.NORMAL);
        assertEquals("req-from-unreliable-api", notifyApi.send(ANY_REQUEST));
        assertEquals(requestsWhenBlocked + 1, api.requests());
    }

    /**
     * 让接入服务卡死，调用到熔断器打开为止
     */
    private void openTheBreaker() {
        api.behave(UnreliableApiServer.Behaviour.HANG);
        for (int i = 0; i < NotifyApiCircuitBreakerRules.FAILURE_COUNT; i++) {
            assertThrows(UpstreamUnavailableException.class, () -> notifyApi.send(ANY_REQUEST));
        }
        assertThrows(UpstreamCircuitOpenException.class, () -> notifyApi.send(ANY_REQUEST));
    }
}
