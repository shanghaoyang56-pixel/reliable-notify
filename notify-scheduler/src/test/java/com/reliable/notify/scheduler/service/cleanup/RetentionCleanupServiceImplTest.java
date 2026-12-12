package com.reliable.notify.scheduler.service.cleanup;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.scheduler.client.NotifyApiClient;
import com.reliable.notify.scheduler.client.NotifySenderClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.ResourceAccessException;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 清理一轮的编排逻辑的单元测试：算出来的截止时间和参数有没有原样传给各个服务、锁的三种结果分别怎么处理、
 * 有的服务联系不上时怎么办。
 * 分批、停顿这些在 notify-common 的 RetentionCleanupWorkerTest 里；每一批里的 SQL 在真实 MySQL 上删得对不对，
 * 见接入服务的 OutboxRetentionCleanupTest 和发送服务的 SendRetentionCleanupTest
 */
@ExtendWith(MockitoExtension.class)
class RetentionCleanupServiceImplTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 11, 3, 30);
    private static final LocalDateTime TEN_DAYS_AGO = NOW.minusDays(10);

    @Mock
    private NotifyApiClient notifyApiClient;
    @Mock
    private NotifySenderClient notifySenderClient;
    @Mock
    private RedissonClient redissonClient;
    @Mock
    private RLock lock;

    @InjectMocks
    private RetentionCleanupServiceImpl retentionCleanupService;

    private RetentionProperties properties;

    @BeforeEach
    void setUp() throws Exception {
        // 默认配置：保留 10 天、每批 1000 条、一轮最多 1000 批、批间停顿 200 毫秒
        properties = new RetentionProperties();
        properties.setRetentionDays(10);
        ReflectionTestUtils.setField(retentionCleanupService, "properties", properties);
        ReflectionTestUtils.setField(retentionCleanupService, "clock",
                Clock.fixed(NOW.atZone(ZoneId.of("Asia/Shanghai")).toInstant(), ZoneId.of("Asia/Shanghai")));
        // 锁一抢就到。用不到这些桩的用例不算「多余的桩」
        lenient().when(redissonClient.getLock("notify:cleanup:retention")).thenReturn(lock);
        lenient().when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        // 抢到锁之后，释放前会先确认「锁还在当前线程手里」
        lenient().when(lock.isHeldByCurrentThread()).thenReturn(true);
        // 两个服务都正常接下
        lenient().when(notifyApiClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));
        lenient().when(notifySenderClient.triggerCleanup(any())).thenReturn(CommonResult.success(true));
    }

    // ====================================
    // 传给各个服务的参数
    // ====================================

    @Test
    void testBothServicesAreNotifiedWithTheConfiguredParameters() {
        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(List.of("接入服务", "发送服务"), result.triggered(), "两个服务都接下了");
        assertEquals(List.of(), result.unavailable());
        // 保留多久、每批多大只在定时服务配一处，算好了原样传过去。截止时间 = 现在 − notify.cleanup.retention-days
        ArgumentCaptor<RetentionCleanupRequest> request = ArgumentCaptor.forClass(RetentionCleanupRequest.class);
        verify(notifyApiClient).triggerCleanup(request.capture());
        verify(notifySenderClient).triggerCleanup(request.capture());
        assertEquals(TEN_DAYS_AGO, request.getValue().cutoff(), "截止时间 = 现在 − notify.cleanup.retention-days");
        assertEquals(1000, request.getValue().batchSize());
        assertEquals(1000, request.getValue().maxBatches());
        assertEquals(200L, request.getValue().batchIntervalMs());
        assertEquals(TEN_DAYS_AGO, result.cutoff());
        assertTrue(result.lockAcquired());
        assertFalse(result.skipped());
    }

    @Test
    void testExplicitParametersArePassedThrough() {
        LocalDateTime cutoff = NOW.minusDays(3);

        retentionCleanupService.cleanup(cutoff, 7, 9, 11);

        ArgumentCaptor<RetentionCleanupRequest> request = ArgumentCaptor.forClass(RetentionCleanupRequest.class);
        verify(notifyApiClient).triggerCleanup(request.capture());
        assertEquals(new RetentionCleanupRequest(cutoff, 7, 9, 11), request.getValue());
    }

    @Test
    void testAServiceThatIsStillCleaningIsCountedAsNotified() {
        // 那个服务上一轮还没跑完，这一次没有重复触发。它已经知道要清了，不算失联
        when(notifySenderClient.triggerCleanup(any())).thenReturn(CommonResult.success(false));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(List.of("接入服务", "发送服务"), result.triggered());
        assertEquals(List.of(), result.unavailable());
    }

    // ====================================
    // 有服务联系不上
    // ====================================

    @Test
    void testApiBeingDownDoesNotStopTheSenderFromBeingNotified() {
        // 接入服务连不上：它名下的过期数据这一轮没清，但发送服务那边照常
        when(notifyApiClient.triggerCleanup(any())).thenThrow(new ResourceAccessException("I/O error: Connection refused"));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(List.of("发送服务"), result.triggered());
        assertEquals(List.of("接入服务"), result.unavailable(), "要让调用方知道哪一部分没清到");
        verify(notifySenderClient).triggerCleanup(any());
    }

    @Test
    void testBothBeingDownIsReportedWithoutThrowing() {
        // 定时任务里不能抛异常出去：记下来是哪两个服务没联系上，留到下一轮
        when(notifyApiClient.triggerCleanup(any())).thenThrow(new ResourceAccessException("I/O error"));
        when(notifySenderClient.triggerCleanup(any())).thenThrow(new ResourceAccessException("I/O error"));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(List.of(), result.triggered());
        assertEquals(List.of("接入服务", "发送服务"), result.unavailable());
        // 没有哪一个被漏掉
        verify(notifyApiClient).triggerCleanup(any());
        verify(notifySenderClient).triggerCleanup(any());
    }

    @Test
    void testAServiceThatAnswersWithAnErrorIsCountedAsUnavailable() {
        // 连上了，但它回答了一个业务错误：这一轮也没清到
        when(notifySenderClient.triggerCleanup(any())).thenReturn(CommonResult.error(500, "系统内部异常"));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(List.of("接入服务"), result.triggered());
        assertEquals(List.of("发送服务"), result.unavailable());
    }

    // ====================================
    // 分布式锁
    // ====================================

    @Test
    void testCleanupIsSkippedWhenAnotherInstanceHoldsTheLock() throws Exception {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(false);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertTrue(result.skipped(), "锁在别人手里时，这一轮应该跳过");
        verifyNoInteractions(notifyApiClient, notifySenderClient);
        // 没抢到锁，也就没有锁要释放
        verify(lock, never()).unlock();
    }

    @Test
    void testReleasesLockWhenDone() {
        retentionCleanupService.cleanup();

        verify(lock).unlock();
    }

    @Test
    void testReleasesLockEvenWhenAServiceCannotBeReached() {
        when(notifyApiClient.triggerCleanup(any())).thenThrow(new ResourceAccessException("I/O error"));

        retentionCleanupService.cleanup();

        // 一个服务联系不上不影响释放锁，不会把别的实例一直挡在外面
        verify(lock).unlock();
    }

    @Test
    void testStillTriggersBothWhenRedisUnavailable() throws Exception {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenThrow(new RedisException("Unable to connect to Redis server"));

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertFalse(result.skipped(), "Redis 不可用也要触发，不能让过期数据一直留着");
        assertFalse(result.lockAcquired(), "没加上锁，要让调用方知道");
        assertEquals(List.of("接入服务", "发送服务"), result.triggered());
        verify(lock, never()).unlock();
    }
}
