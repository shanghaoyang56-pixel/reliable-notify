package com.reliable.notify.scheduler.service.cleanup;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

/**
 * 过期数据的清理：删掉保留期之外的 outbox 消息和状态变更日志。定时触发见 RetentionCleanupJob
 *
 * 删什么、留什么：
 * - outbox_message：只删已经投递成功（SENT）、并且在保留期之外的。还没投递的（NEW）一条都不碰，它们还在等着被投递
 * - send_record_log：删保留期之外的
 * - send_record：不删。每条通知的最终状态在这里，查链路时主体还得在，只是很老的记录查不到逐次的状态变更了
 *
 * 为什么分批删：一张表里积压了几百万行过期数据时，一条 DELETE 删完就是一个大事务，undo log 很大、锁持有的时间很长，
 * 主从延迟也会被拉大。这里每批 1000 条、一批一个短事务，批与批之间停顿一下，给正常的读写留出空隙。
 * 代价是一轮清理要跑得久一些，所以它不能占用其他定时任务共用的那个调度线程，见 RetentionCleanupJob
 *
 * 多实例：和定时提醒一样用 Redisson 锁，同一时刻只有一个实例在清理。锁不是为了正确性：
 * 每一批都是先查出这一批的 id、再按 id 删，两个实例同时删同一批时，后删的那个删到 0 行，不会出错。
 * 所以 Redis 不可用时照常清理，不因为这个让过期数据一直留着
 */
@Slf4j
@Service
public class RetentionCleanupServiceImpl implements RetentionCleanupService {

    /**
     * 清理任务的分布式锁。所有实例用的是同一把锁
     */
    private static final String LOCK_KEY = "notify:cleanup:retention";

    @Resource
    private RetentionBatchDeleter retentionBatchDeleter;
    @Resource
    private RetentionProperties properties;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private Clock clock;

    @Override
    public RetentionCleanupResult cleanup() {
        LocalDateTime cutoff = LocalDateTime.now(clock).minusDays(properties.getRetentionDays());
        return cleanup(cutoff, properties.getBatchSize(), properties.getMaxBatchesPerRun(),
                properties.getBatchIntervalMs());
    }

    @Override
    public RetentionCleanupResult cleanup(LocalDateTime cutoff, int batchSize, int maxBatches, long batchIntervalMs) {
        // 1. 抢分布式锁。锁在别的实例手里时这一轮直接跳过，留到下一轮
        RLock lock = redissonClient.getLock(LOCK_KEY);
        LockOutcome lockOutcome = tryLock(lock);
        if (lockOutcome == LockOutcome.HELD_BY_OTHER) {
            log.info("[cleanup][别的实例正在清理，本轮跳过]");
            return RetentionCleanupResult.skipped(cutoff);
        }
        try {
            // 2. 先清 outbox，再清日志
            BatchRun outbox = deleteInBatches(batchSize, maxBatches, batchIntervalMs,
                    size -> retentionBatchDeleter.deleteSentOutboxBefore(cutoff, size));
            BatchRun logs = deleteInBatches(batchSize, maxBatches, batchIntervalMs,
                    size -> retentionBatchDeleter.deleteLogsBefore(cutoff, size));

            RetentionCleanupResult result = new RetentionCleanupResult(cutoff, lockOutcome == LockOutcome.ACQUIRED,
                    false, outbox.deleted(), outbox.batches(), logs.deleted(), logs.batches());
            if (outbox.deleted() + logs.deleted() > 0) {
                log.info("[cleanup][清理完成：截止时间 {} 之前的数据，outbox 删了 {} 条（{} 批），日志删了 {} 条（{} 批）]",
                        cutoff, outbox.deleted(), outbox.batches(), logs.deleted(), logs.batches());
            }
            return result;
        } finally {
            if (lockOutcome == LockOutcome.ACQUIRED) {
                unlock(lock);
            }
        }
    }

    /**
     * 一批一批地删，直到某一批没删满（说明过期的都删完了），或者已经删到 maxBatches 批。没删完的留到下一轮
     */
    private BatchRun deleteInBatches(int batchSize, int maxBatches, long batchIntervalMs, BatchDeletion deletion) {
        int deleted = 0;
        int batches = 0;
        while (batches < maxBatches) {
            int deletedThisBatch = deletion.delete(batchSize);
            if (deletedThisBatch == 0) {
                // 没有可删的了
                break;
            }
            deleted += deletedThisBatch;
            batches++;
            if (deletedThisBatch < batchSize) {
                // 最后一批没删满，过期的已经删完，不用再多查一次
                break;
            }
            pauseBetweenBatches(batchIntervalMs);
        }
        return new BatchRun(deleted, batches);
    }

    private void pauseBetweenBatches(long batchIntervalMs) {
        if (batchIntervalMs <= 0) {
            return;
        }
        try {
            Thread.sleep(batchIntervalMs);
        } catch (InterruptedException ex) {
            // 应用要关了：停在这里，上面 finally 里会把锁释放掉。已经删掉的批次都提交了，剩下的下一轮接着删
            Thread.currentThread().interrupt();
            throw new IllegalStateException("清理被中断", ex);
        }
    }

    private LockOutcome tryLock(RLock lock) {
        try {
            // 和定时提醒一样：等待时间传 0，抢不到立刻返回；不传持有时间，由 Redisson 的看门狗自动续期，
            // 清理得再久锁也不会中途过期；进程挂掉之后看门狗跟着没了，锁会在超时后自动释放
            return lock.tryLock(0, TimeUnit.SECONDS) ? LockOutcome.ACQUIRED : LockOutcome.HELD_BY_OTHER;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("抢锁时被中断", ex);
        } catch (RedisException ex) {
            log.warn("[tryLock][Redis 不可用，这一轮不加锁清理。原因: {}]", ex.toString());
            return LockOutcome.REDIS_UNAVAILABLE;
        }
    }

    private void unlock(RLock lock) {
        try {
            // 只有还持有这把锁时才释放。Redis 中途重启过的话锁已经不在了，它会自己过期
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        } catch (RedisException ex) {
            log.warn("[unlock][释放锁失败，它会在超时后自动过期。原因: {}]", ex.toString());
        }
    }

    /**
     * 删一批数据，返回删了多少条
     */
    @FunctionalInterface
    private interface BatchDeletion {

        int delete(int batchSize);
    }

    /**
     * 一张表这一轮的清理结果
     */
    private record BatchRun(int deleted, int batches) {
    }

    private enum LockOutcome {

        /**
         * 抢到了，清理结束后要释放
         */
        ACQUIRED,

        /**
         * 锁在别的实例手里，这一轮不清理
         */
        HELD_BY_OTHER,

        /**
         * Redis 不可用，没法加锁。照常清理：删除是按 id 进行的，重复执行不会出错
         */
        REDIS_UNAVAILABLE
    }
}
