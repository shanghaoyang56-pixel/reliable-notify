package com.reliable.notify.scheduler.service.cleanup;

import java.time.LocalDateTime;

/**
 * 一轮清理的统计
 *
 * @param cutoff        这个时间之前的数据才算过期
 * @param lockAcquired  这一轮有没有拿到分布式锁。没跳过又没拿到锁，说明 Redis 不可用，是没加锁清理的
 * @param skipped       true 表示另一个实例正在清理，这一轮什么都没做
 * @param outboxDeleted 删掉了多少条已投递的 outbox 消息
 * @param outboxBatches outbox 删了几批
 * @param logDeleted    删掉了多少条状态变更日志
 * @param logBatches    日志删了几批
 */
public record RetentionCleanupResult(LocalDateTime cutoff, boolean lockAcquired, boolean skipped,
                                     int outboxDeleted, int outboxBatches, int logDeleted, int logBatches) {

    public static RetentionCleanupResult skipped(LocalDateTime cutoff) {
        return new RetentionCleanupResult(cutoff, false, true, 0, 0, 0, 0);
    }
}
