package com.reliable.notify.common.rpc;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.LocalDateTime;

/**
 * 触发一次过期数据清理的参数。
 *
 * 清理什么时候跑、保留多少天，都只在定时服务里配（notify.cleanup）。到点了它把算好的参数交给各个服务，
 * 各服务删自己的表：表的归属不因为清理而改变，定时服务的账号也碰不到那些表
 *
 * @param cutoff          这个时间之前的数据才算过期
 * @param batchSize       每批删多少条
 * @param maxBatches      每张表最多删多少批，删不完的留到下一轮
 * @param batchIntervalMs 批与批之间停顿多少毫秒
 */
public record RetentionCleanupRequest(
        // 时间在线上怎么写，写死在这里：不随两端 ObjectMapper 的配置变（默认配置下 LocalDateTime 会被写成数组）
        @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss") LocalDateTime cutoff,
        int batchSize, int maxBatches, long batchIntervalMs) {
}
