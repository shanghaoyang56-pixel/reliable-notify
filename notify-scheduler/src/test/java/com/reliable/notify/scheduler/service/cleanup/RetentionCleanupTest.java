package com.reliable.notify.scheduler.service.cleanup;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.scheduler.client.NotifyApiClient;
import com.reliable.notify.scheduler.client.NotifySenderClient;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 过期数据清理的触发 + 真实 Redis 的集成测试。
 * 验证的是「别的实例拿着锁时会不会跳过」「配置里的保留天数有没有用上」。
 * 锁的三种结果、有服务联系不上时怎么办见 RetentionCleanupServiceImplTest；
 * 真正删除的逻辑见接入服务的 OutboxRetentionCleanupTest 和发送服务的 SendRetentionCleanupTest
 *
 * 两个 Feign 客户端用 Mock 顶替：接入服务和发送服务不在测试进程里，删表的事不归定时服务管了
 */
@Tag("mysql")
// 保留天数改成 10 天，用来验证 cleanup() 用的是配置里的天数
@SpringBootTest(properties = "notify.cleanup.retention-days=10")
class RetentionCleanupTest extends IntegrationTestBase {

    /**
     * RetentionCleanupServiceImpl 里分布式锁的 key
     */
    private static final String LOCK_KEY = "notify:cleanup:retention";

    @Resource
    private RetentionCleanupService retentionCleanupService;
    @Resource
    private RedissonClient redissonClient;

    @MockitoBean
    private NotifyApiClient notifyApiClient;
    @MockitoBean
    private NotifySenderClient notifySenderClient;

    @Test
    void testCleanupUsesTheConfiguredRetentionDays() {
        when(notifyApiClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));
        when(notifySenderClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        // 保留期配置的是 10 天：截止时间 = 现在 − 10 天。用例本身只跑几百毫秒，所以截止时间落在
        // 「调用前 10 天」到「调用后 10 天」之间，精确到秒足够把它和别的保留天数区分开
        ArgumentCaptor<RetentionCleanupRequest> request = ArgumentCaptor.forClass(RetentionCleanupRequest.class);
        verify(notifyApiClient).triggerCleanup(request.capture());
        verify(notifySenderClient).triggerCleanup(request.capture());
        Duration age = Duration.between(request.getValue().cutoff(), LocalDateTime.now());
        assertEquals(10, age.toDays(), "截止时间应该是 10 天前");
        assertEquals(request.getValue().cutoff(), result.cutoff());
        assertEquals(List.of("接入服务", "发送服务"), result.triggered());
    }

    @Test
    void testCleanupIsSkippedWhileAnotherInstanceHoldsTheLock() throws Exception {
        // 当前线程先拿住锁，扮演「另一个实例」。Redisson 的锁是按线程区分的，
        // 所以换一个线程来清理，看到的就是另一个实例持锁时的情形
        RLock lock = redissonClient.getLock(LOCK_KEY);
        lock.lock();
        try {
            RetentionCleanupResult result = runInOtherThread();

            assertTrue(result.skipped(), "锁在别人手里时，这一轮应该跳过");
            // 跳过的这一轮谁也不通知
            verifyNoInteractions(notifyApiClient, notifySenderClient);
        } finally {
            lock.unlock();
        }

        // 锁释放之后，下一个实例照常触发
        when(notifyApiClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));
        when(notifySenderClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));
        assertEquals(List.of("接入服务", "发送服务"), runInOtherThread().triggered(), "锁释放之后照常触发");
    }

    private RetentionCleanupResult runInOtherThread() throws Exception {
        return CompletableFuture.supplyAsync(() -> retentionCleanupService.cleanup())
                .get(30, TimeUnit.SECONDS);
    }
}
