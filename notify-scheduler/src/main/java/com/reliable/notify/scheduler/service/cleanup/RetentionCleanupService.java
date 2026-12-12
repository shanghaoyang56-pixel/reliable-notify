package com.reliable.notify.scheduler.service.cleanup;

import java.time.LocalDateTime;

/**
 * 过期数据的清理。定时触发见 RetentionCleanupJob
 */
public interface RetentionCleanupService {

    /**
     * 按配置的保留天数清理一轮
     */
    RetentionCleanupResult cleanup();

    /**
     * 删掉 cutoff 之前的过期数据。
     * cleanup() 从配置里读出参数之后调用它；测试里用它指定批的大小和最多的批数
     *
     * @param batchSize       每批删多少条
     * @param maxBatches      每张表最多删多少批
     * @param batchIntervalMs 批与批之间停顿多少毫秒
     */
    RetentionCleanupResult cleanup(LocalDateTime cutoff, int batchSize, int maxBatches, long batchIntervalMs);
}
