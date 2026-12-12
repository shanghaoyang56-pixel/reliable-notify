package com.reliable.notify.scheduler.service.cleanup;

import java.time.LocalDateTime;

/**
 * 过期数据的清理。定时触发见 RetentionCleanupJob
 *
 * 这个服务只负责「什么时候清、按什么参数清」：到点了它通知接入服务和发送服务，各个服务删自己名下的表。
 * 定时服务的数据库账号只有 patent_fee 的权限，碰不到那些表，也不应该碰
 */
public interface RetentionCleanupService {

    /**
     * 按配置的保留天数清理一轮
     */
    RetentionCleanupResult cleanup();

    /**
     * 用给定的参数清理一轮。
     * cleanup() 从配置里读出参数之后调用它；测试里用它指定保留多久、每批多大
     *
     * @param cutoff          这个时间之前的数据才算过期
     * @param batchSize       每批删多少条
     * @param maxBatches      每张表最多删多少批
     * @param batchIntervalMs 批与批之间停顿多少毫秒
     */
    RetentionCleanupResult cleanup(LocalDateTime cutoff, int batchSize, int maxBatches, long batchIntervalMs);
}
