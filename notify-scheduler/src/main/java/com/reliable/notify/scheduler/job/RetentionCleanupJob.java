package com.reliable.notify.scheduler.job;

import com.reliable.notify.scheduler.service.cleanup.RetentionCleanupResult;
import com.reliable.notify.scheduler.service.cleanup.RetentionCleanupService;
import jakarta.annotation.Resource;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 过期数据的定时清理。清理逻辑在 RetentionCleanupService 里，这里只负责按时触发
 */
@Component
@Slf4j
public class RetentionCleanupJob {

    @Resource
    private RetentionCleanupService retentionCleanupService;

    /**
     * 清理专用的线程，只有一条：上一轮没跑完时，下一轮排在它后面，不会两轮同时清理
     *
     * 不直接在调度线程里清理：所有定时任务共用一个调度线程，它默认只有 1 条线程，转发器每 100 毫秒就要在上面跑一轮。
     * 清理一轮可能要几分钟，占着它的话，这期间 outbox 里的消息一条都投递不出去
     */
    private final ExecutorService worker = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "retention-cleanup");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * 每天 notify.cleanup.cron 指定的时间跑一次，默认凌晨 3 点半
     */
    @Scheduled(cron = "${notify.cleanup.cron:0 30 3 * * *}")
    public void cleanup() {
        // 只是把任务交给专用线程，调度线程立刻空出来
        worker.execute(this::runCleanup);
    }

    private void runCleanup() {
        try {
            RetentionCleanupResult result = retentionCleanupService.cleanup();
            log.info("[cleanup][过期数据清理完成：{}]", result);
        } catch (Exception ex) {
            // 后台任务：任何异常都不能让它悄悄死掉。没删掉的留到下一轮
            log.error("[cleanup][本轮清理失败，下一轮重试]", ex);
        }
    }

    @PreDestroy
    public void shutdown() {
        // 应用要关了，不再开始新的批次。正在删的那一批要么提交、要么回滚，哪一种都不会留下半批，因为一批是一个事务
        worker.shutdownNow();
    }
}
