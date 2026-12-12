package com.reliable.notify.scheduler.job;

import com.reliable.notify.scheduler.service.cleanup.RetentionCleanupResult;
import com.reliable.notify.scheduler.service.cleanup.RetentionCleanupService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 清理任务的触发方式：清理必须在它自己的线程里跑，不能占用所有定时任务共用的那条调度线程
 */
@ExtendWith(MockitoExtension.class)
class RetentionCleanupJobTest {

    @Mock
    private RetentionCleanupService retentionCleanupService;

    @InjectMocks
    private RetentionCleanupJob job;

    @AfterEach
    void shutdownWorker() {
        job.shutdown();
    }

    @Test
    void testCleanupRunsOnItsOwnThreadNotOnTheSchedulingThread() {
        AtomicReference<String> threadUsed = new AtomicReference<>();
        when(retentionCleanupService.cleanup()).thenAnswer(invocation -> {
            threadUsed.set(Thread.currentThread().getName());
            return new RetentionCleanupResult(LocalDateTime.now(), true, false, List.of("接入服务", "发送服务"), List.of());
        });
        // 调用 job.cleanup() 的线程，就是平时跑定时任务的那条调度线程
        String schedulingThread = Thread.currentThread().getName();

        job.cleanup();

        verify(retentionCleanupService, timeout(5000)).cleanup();
        assertEquals("retention-cleanup", threadUsed.get(), "清理应该在它自己的线程里跑");
        assertNotEquals(schedulingThread, threadUsed.get(), "清理不能占用调度线程，否则这期间转发器一轮都跑不了");
    }

    @Test
    void testAFailedRunDoesNotKillTheWorkerThread() {
        // 第一次清理抛异常，第二次正常
        when(retentionCleanupService.cleanup())
                .thenThrow(new IllegalStateException("数据库连不上"))
                .thenReturn(new RetentionCleanupResult(LocalDateTime.now(), true, false, List.of("接入服务", "发送服务"), List.of()));

        job.cleanup();
        job.cleanup();

        // 第一次失败之后第二次照样执行了：专用线程没有因为一次异常而死掉
        verify(retentionCleanupService, timeout(5000).times(2)).cleanup();
    }
}
