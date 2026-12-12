package com.reliable.notify.scheduler.service.cleanup;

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

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 清理一轮的编排逻辑的单元测试：每批删多少、什么时候停、批与批之间停不停、锁的三种结果分别怎么处理。
 * 每一批里的 SQL 在真实 MySQL 上删得对不对见 RetentionCleanupTest
 */
@ExtendWith(MockitoExtension.class)
class RetentionCleanupServiceImplTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 11, 3, 30);
    private static final LocalDateTime TEN_DAYS_AGO = NOW.minusDays(10);

    @Mock
    private RetentionBatchDeleter retentionBatchDeleter;
    @Mock
    private RedissonClient redissonClient;
    @Mock
    private RLock lock;

    @InjectMocks
    private RetentionCleanupServiceImpl retentionCleanupService;

    private RetentionProperties properties;

    @BeforeEach
    void setUp() throws Exception {
        // 默认配置：保留 10 天、每批 1000 条、一轮最多 1000 批。批与批之间不停顿，用例不用真的等
        properties = new RetentionProperties();
        properties.setRetentionDays(10);
        properties.setBatchIntervalMs(0);
        ReflectionTestUtils.setField(retentionCleanupService, "properties", properties);
        ReflectionTestUtils.setField(retentionCleanupService, "clock",
                Clock.fixed(NOW.atZone(ZoneId.of("Asia/Shanghai")).toInstant(), ZoneId.of("Asia/Shanghai")));
        // 锁一抢就到。用不到这些桩的用例不算「多余的桩」
        lenient().when(redissonClient.getLock("notify:cleanup:retention")).thenReturn(lock);
        lenient().when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        // 抢到锁之后，释放前会先确认「锁还在当前线程手里」
        lenient().when(lock.isHeldByCurrentThread()).thenReturn(true);
    }

    // ====================================
    // 分批
    // ====================================

    @Test
    void testDeletesInBatchesUntilABatchIsNotFull() {
        // outbox 三批才删完，最后一批没删满；日志一批就删完了
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenReturn(1000, 1000, 500);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(200);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(2500, result.outboxDeleted(), "outbox 删掉的条数");
        assertEquals(3, result.outboxBatches(), "outbox 删了三批");
        assertEquals(200, result.logDeleted(), "日志删掉的条数");
        assertEquals(1, result.logBatches(), "日志删了一批");
        // 最后一批没删满，就知道已经删完，不会再多查一次
        verify(retentionBatchDeleter, times(3)).deleteSentOutboxBefore(any(), anyInt());
        verify(retentionBatchDeleter, times(1)).deleteLogsBefore(any(), anyInt());
    }

    @Test
    void testNothingToDeleteDoesNotCountAsABatch() {
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(0, result.outboxDeleted());
        assertEquals(0, result.outboxBatches(), "没删到东西的那一次不算一批");
        assertEquals(0, result.logDeleted());
        assertEquals(0, result.logBatches());
        assertEquals(TEN_DAYS_AGO, result.cutoff(), "截止时间是「现在 − 保留天数」");
    }

    @Test
    void testStopsAfterMaxBatchesAndLeavesTheRestToTheNextRun() {
        properties.setBatchSize(10);
        properties.setMaxBatchesPerRun(3);
        // 每一批都删满，光看批次的结果看不出什么时候删完，只能靠「最多删多少批」停下来
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 10)).thenReturn(10);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 10)).thenReturn(10);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertEquals(30, result.outboxDeleted(), "10 条一批，删了 3 批");
        assertEquals(3, result.outboxBatches(), "到上限就停，剩下的留到下一轮");
        assertEquals(3, result.logBatches());
        verify(retentionBatchDeleter, times(3)).deleteSentOutboxBefore(any(), anyInt());
    }

    @Test
    void testPausesBetweenBatches() {
        // 记下每一批开始的时间。第一批删满了，还会有第二批；两批之间至少隔了配置的停顿时间
        List<Long> startedAt = new CopyOnWriteArrayList<>();
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenAnswer(invocation -> {
            startedAt.add(System.nanoTime());
            return startedAt.size() == 1 ? 1000 : 0;
        });
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);

        retentionCleanupService.cleanup(TEN_DAYS_AGO, 1000, 1000, 200);

        assertEquals(2, startedAt.size(), "第一批删满了，还会再查一次");
        long gapMillis = TimeUnit.NANOSECONDS.toMillis(startedAt.get(1) - startedAt.get(0));
        // 线程睡眠只会睡过头，不会睡不够，所以「至少 200 毫秒」是确定的
        assertTrue(gapMillis >= 200, "两批之间应该停顿至少 200 毫秒，实际 " + gapMillis + " 毫秒");
    }

    // ====================================
    // 分布式锁
    // ====================================

    @Test
    void testCleanupIsSkippedWhenAnotherInstanceHoldsTheLock() throws Exception {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(false);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertTrue(result.skipped(), "锁在别人手里时，这一轮应该跳过");
        verifyNoInteractions(retentionBatchDeleter);
        // 没抢到锁，也就没有锁要释放
        verify(lock, never()).unlock();
    }

    @Test
    void testReleasesLockWhenDone() {
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertFalse(result.skipped());
        assertTrue(result.lockAcquired());
        verify(lock).unlock();
    }

    @Test
    void testReleasesLockWhenCleanupFails() {
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000))
                .thenThrow(new IllegalStateException("数据库连不上"));

        // 异常往上抛，同时锁已经释放，不会把别的实例一直挡在外面
        assertThrows(IllegalStateException.class, retentionCleanupService::cleanup);
        verify(lock).unlock();
    }

    @Test
    void testStillRunsWhenRedisUnavailable() throws Exception {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenThrow(new RedisException("Unable to connect to Redis server"));
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenReturn(7);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);

        RetentionCleanupResult result = retentionCleanupService.cleanup();

        assertFalse(result.skipped(), "Redis 不可用也要清理，不能让过期数据一直留着");
        assertFalse(result.lockAcquired(), "没加上锁，要让调用方知道");
        assertEquals(7, result.outboxDeleted());
        verify(lock, never()).unlock();
    }

    @Test
    void testCutoffIsNowMinusConfiguredRetentionDays() {
        when(retentionBatchDeleter.deleteSentOutboxBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);
        when(retentionBatchDeleter.deleteLogsBefore(TEN_DAYS_AGO, 1000)).thenReturn(0);

        retentionCleanupService.cleanup();

        ArgumentCaptor<LocalDateTime> cutoff = ArgumentCaptor.forClass(LocalDateTime.class);
        verify(retentionBatchDeleter).deleteSentOutboxBefore(cutoff.capture(), eq(1000));
        assertEquals(NOW.minusDays(10), cutoff.getValue(), "截止时间 = 现在 − notify.cleanup.retention-days");
    }
}
