package com.reliable.notify.common.cleanup;

import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 一个服务内部「过期数据清理」的执行者：分批删，在自己的线程里跑。
 *
 * 定时服务到点后调用各个服务的内部接口，服务收到后用这个类在后台清理自己名下的表。
 * 哪些表、怎么删由使用它的服务传进来，所以它不依赖任何一张具体的表，也不依赖 Spring 和 Redis
 *
 * 为什么分批删：一张表里积压了几百万行过期数据时，一条 DELETE 删完就是一个大事务，undo log 很大、锁持有的时间很长，
 * 主从延迟也会被拉大。所以每一批只删一批的量、一批一个短事务，批与批之间停顿一下，给正常的读写留出空隙
 *
 * 为什么不占着请求线程：清理一轮可能要几分钟，而服务之间的调用（定时服务 → 这里）是一次 HTTP 请求，
 * 让它等着不合适。所以 {@link #trigger} 只是把任务交给专用线程就返回
 *
 * 多实例：清理统一由定时服务触发，定时服务那边有分布式锁，同一时刻只有一个定时服务在触发，
 * 而它的一次调用只会落到这个服务的某一个实例上。所以这里不需要分布式锁，只需要保证同一个实例里上一轮没跑完时不重复开始
 * （就算真的有两个实例同时删也不会出错：每一批都是「查出这一批的 id、再按 id 删」，后删的那个删到 0 行）
 */
@Slf4j
public final class RetentionCleanupWorker {

    /**
     * 删一批数据，返回这一批删了多少条。一批一个事务，由使用它的服务保证
     */
    @FunctionalInterface
    public interface BatchDeletion {

        /**
         * @param cutoff    这个时间之前的数据才算过期
         * @param batchSize 这一批最多删多少条
         * @return 这一批删了多少条，0 表示已经没有过期的了
         */
        int delete(LocalDateTime cutoff, int batchSize);
    }

    /**
     * 交给它清理的一张表
     *
     * @param name 表名，只用于日志
     */
    public record Table(String name, BatchDeletion deletion) {
    }

    /**
     * 一张表这一轮的清理结果
     */
    public record TableResult(String table, int deleted, int batches) {
    }

    /**
     * 一轮清理的结果
     *
     * @param cutoff 这个时间之前的数据才算过期
     */
    public record Report(LocalDateTime cutoff, List<TableResult> tables) {

        public int deleted() {
            return tables.stream().mapToInt(TableResult::deleted).sum();
        }
    }

    /**
     * 哪个服务在清理，只用于日志
     */
    private final String owner;

    private final List<Table> tables;

    /**
     * 上一轮清理是不是还在跑。定时服务每隔一段时间触发一次，上一轮没跑完时不重复排队
     */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * 清理专用的线程，只有一条：上一轮没跑完时下一轮不会开始，不会两轮同时清理
     */
    private final ExecutorService worker;

    public RetentionCleanupWorker(String owner, List<Table> tables) {
        this.owner = owner;
        this.tables = List.copyOf(tables);
        this.worker = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "retention-cleanup");
            // 守护线程：应用关闭时不会因为还在删而退不出去
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * 让这个服务清理一轮。只是把任务交给专用线程，立刻返回。
     *
     * @return true 表示已经接下这一轮；false 表示上一轮还没跑完，这次不重复触发
     */
    public boolean trigger(RetentionCleanupRequest request) {
        if (!running.compareAndSet(false, true)) {
            log.info("[trigger][{}：上一轮清理还没跑完，这一次不重复触发]", owner);
            return false;
        }
        try {
            worker.execute(() -> {
                try {
                    cleanup(request);
                } catch (InterruptedException ex) {
                    // 应用要关了：已经删掉的批次都提交了，剩下的下一轮接着删
                    Thread.currentThread().interrupt();
                    log.warn("[trigger][{}：清理被中断，剩下的留到下一轮。原因: {}]", owner, ex.toString());
                } catch (Exception ex) {
                    // 后台任务：任何异常都不能让它悄悄死掉。没删掉的留到下一轮
                    log.error("[trigger][{}：这一轮清理失败，下一轮重试]", owner, ex);
                } finally {
                    running.set(false);
                }
            });
        } catch (RuntimeException ex) {
            // 线程池已经关了（应用正在退出）：把状态改回去，不然之后永远被当成「还在跑」
            running.set(false);
            throw ex;
        }
        return true;
    }

    /**
     * 上一轮清理是不是还在跑
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * 真正清理一轮，在调用它的线程里同步执行。{@link #trigger} 在专用线程里调用它，测试里可以直接调用它
     */
    public Report cleanup(RetentionCleanupRequest request) throws InterruptedException {
        // 一张表一张表地清
        List<TableResult> results = new ArrayList<>();
        for (Table table : tables) {
            results.add(deleteInBatches(table, request));
        }
        Report report = new Report(request.cutoff(), results);
        if (report.deleted() > 0) {
            log.info("[cleanup][{}：清理完成，截止时间 {} 之前的数据，{}]", owner, request.cutoff(), results);
        }
        return report;
    }

    /**
     * 一批一批地删，直到某一批没删满（说明过期的都删完了），或者已经删到 maxBatches 批。没删完的留到下一轮
     */
    private TableResult deleteInBatches(Table table, RetentionCleanupRequest request) throws InterruptedException {
        int deleted = 0;
        int batches = 0;
        while (batches < request.maxBatches()) {
            int deletedThisBatch = table.deletion().delete(request.cutoff(), request.batchSize());
            if (deletedThisBatch == 0) {
                // 没有可删的了
                break;
            }
            deleted += deletedThisBatch;
            batches++;
            if (deletedThisBatch < request.batchSize()) {
                // 最后一批没删满，过期的已经删完，不用再多查一次
                break;
            }
            pauseBetweenBatches(request.batchIntervalMs());
        }
        return new TableResult(table.name(), deleted, batches);
    }

    private void pauseBetweenBatches(long batchIntervalMs) throws InterruptedException {
        if (batchIntervalMs <= 0) {
            return;
        }
        // 等待中被中断（应用要关了）：异常抛出去。已经删掉的批次都提交了，剩下的下一轮接着删
        Thread.sleep(batchIntervalMs);
    }

    /**
     * 应用要关了，不再开始新的批次。正在删的那一批要么提交、要么回滚，哪一种都不会留下半批，因为一批是一个事务
     */
    @PreDestroy
    public void shutdown() {
        worker.shutdownNow();
    }
}
