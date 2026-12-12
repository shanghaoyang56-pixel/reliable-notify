package com.reliable.notify.scheduler.service.cleanup;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 一轮清理的结果
 *
 * @param cutoff       这个时间之前的数据才算过期
 * @param lockAcquired 这一轮有没有拿到分布式锁。没跳过又没拿到锁，说明 Redis 不可用，是没加锁触发的
 * @param skipped      true 表示另一个实例正在触发，这一轮什么都没做
 * @param triggered    接下了这一轮清理的服务。删除在它们各自的线程里进行，各自打印删了多少
 * @param unavailable  这一轮没联系上的服务。它们名下的过期数据这一轮没清，留到下一轮
 */
public record RetentionCleanupResult(LocalDateTime cutoff, boolean lockAcquired, boolean skipped,
                                     List<String> triggered, List<String> unavailable) {

    public static RetentionCleanupResult skipped(LocalDateTime cutoff) {
        return new RetentionCleanupResult(cutoff, false, true, List.of(), List.of());
    }
}
