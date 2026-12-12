package com.reliable.notify.scheduler.service.cleanup;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.scheduler.client.NotifyApiClient;
import com.reliable.notify.scheduler.client.NotifySenderClient;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 过期数据的清理：到点之后通知接入服务和发送服务，各自删掉自己名下过期的数据。定时触发见 RetentionCleanupJob
 *
 * 删什么、留什么：
 * - 接入服务的 outbox_message：只删已经投递成功（SENT）、并且在保留期之外的。还没投递的（NEW）一条都不碰
 * - 发送服务的 send_outbox：同上
 * - 发送服务的 send_record_log：删保留期之外的
 * - send_record：不删。每条通知的最终状态在这里，查链路时主体还得在，只是很老的记录查不到逐次的状态变更了
 *
 * 为什么是「通知」而不是自己删：表的归属不因为清理而改变。拆分前这些表和定时任务在同一个库、同一个账号下；
 * 拆分后每个服务只能读写自己的表，「不准碰别人的表」由数据库强制执行（见 sql/03_accounts.sql），定时服务也一样
 *
 * 删除是异步的：这里调用的是两个服务的内部接口，它们收到就把删除交给自己的线程、立刻返回。
 * 清理一轮可能要几分钟，让定时服务的调度线程等着不合适
 *
 * 多实例：和定时提醒一样用 Redisson 锁，同一时刻只有一个实例在触发。就算 Redis 不可用、没加上锁也不会出错：
 * 同一轮被触发两次，各个服务那边的删除是按 id 进行的，重复执行没有副作用
 */
@Slf4j
@Service
public class RetentionCleanupServiceImpl implements RetentionCleanupService {

    /**
     * 清理任务的分布式锁。所有实例用的是同一把锁
     */
    private static final String LOCK_KEY = "notify:cleanup:retention";

    private static final String API = "接入服务";
    private static final String SENDER = "发送服务";

    @Resource
    private RetentionProperties properties;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private Clock clock;
    @Resource
    private NotifyApiClient notifyApiClient;
    @Resource
    private NotifySenderClient notifySenderClient;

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
            log.info("[cleanup][别的实例正在触发清理，本轮跳过]");
            return RetentionCleanupResult.skipped(cutoff);
        }
        try {
            // 2. 通知各个服务清理自己名下的表。参数在这里算好传过去，保留多久只在这一个地方配
            RetentionCleanupRequest request = new RetentionCleanupRequest(cutoff, batchSize, maxBatches, batchIntervalMs);
            List<String> triggered = new ArrayList<>();
            List<String> unavailable = new ArrayList<>();
            trigger(API, () -> notifyApiClient.triggerCleanup(request), triggered, unavailable);
            trigger(SENDER, () -> notifySenderClient.triggerCleanup(request), triggered, unavailable);

            if (!unavailable.isEmpty()) {
                log.warn("[cleanup][截止时间 {} 之前的清理已触发：{}；没联系上：{}，它们名下的过期数据留到下一轮]",
                        cutoff, triggered, unavailable);
            } else {
                log.info("[cleanup][截止时间 {} 之前的清理已触发：{}，删除在各自的线程里进行]", cutoff, triggered);
            }
            return new RetentionCleanupResult(cutoff, lockOutcome == LockOutcome.ACQUIRED, false, triggered, unavailable);
        } finally {
            if (lockOutcome == LockOutcome.ACQUIRED) {
                unlock(lock);
            }
        }
    }

    /**
     * 通知一个服务清理一轮。它不可用时记下来，不中断对另一个服务的通知
     */
    private void trigger(String service, Supplier<CommonResult<Boolean>> call, List<String> triggered,
                         List<String> unavailable) {
        try {
            CommonResult<Boolean> result = call.get();
            boolean accepted = result != null && (result.getCode() == null || result.getCode() == 0);
            if (accepted) {
                triggered.add(service);
                if (Boolean.FALSE.equals(result.getData())) {
                    log.info("[trigger][{} 上一轮清理还没跑完，这一次没有重复触发]", service);
                }
            } else {
                unavailable.add(service);
                log.warn("[trigger][{} 没有接下这一轮清理：{}]", service, result);
            }
        } catch (Exception ex) {
            // 连不上、超时。它们名下的过期数据这一轮没清，留到下一轮
            unavailable.add(service);
            log.warn("[trigger][通知 {} 清理时对方不可用，留到下一轮。原因: {}]", service, ex.toString());
        }
    }

    private LockOutcome tryLock(RLock lock) {
        try {
            // 和定时提醒一样：等待时间传 0，抢不到立刻返回；不传持有时间，由 Redisson 的看门狗自动续期；
            // 进程挂掉之后看门狗跟着没了，锁会在超时后自动释放
            return lock.tryLock(0, TimeUnit.SECONDS) ? LockOutcome.ACQUIRED : LockOutcome.HELD_BY_OTHER;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("抢锁时被中断", ex);
        } catch (RedisException ex) {
            log.warn("[tryLock][Redis 不可用，这一轮不加锁触发。原因: {}]", ex.toString());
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

    private enum LockOutcome {

        /**
         * 抢到了，触发结束后要释放
         */
        ACQUIRED,

        /**
         * 锁在别的实例手里，这一轮不触发
         */
        HELD_BY_OTHER,

        /**
         * Redis 不可用，没法加锁。照常触发：各个服务那边的删除重复执行不会出错
         */
        REDIS_UNAVAILABLE
    }
}
