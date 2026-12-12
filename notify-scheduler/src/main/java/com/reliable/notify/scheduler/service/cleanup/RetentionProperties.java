package com.reliable.notify.scheduler.service.cleanup;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 过期数据清理的配置，启动时从 application.yml 读入
 */
@Component
@ConfigurationProperties(prefix = "notify.cleanup")
public class RetentionProperties {

    /**
     * 保留多少天。这么多天之前已经投递的 outbox 消息、这么多天之前的状态变更日志会被删掉
     */
    private int retentionDays = 30;

    /**
     * 每批删多少条
     */
    private int batchSize = 1000;

    /**
     * 批与批之间停顿多少毫秒，0 表示不停顿
     */
    private long batchIntervalMs = 200;

    /**
     * 一轮最多删多少批，每张表各算一次。删不完的留到下一轮，免得积压很多的时候一轮跑得太久
     */
    private int maxBatchesPerRun = 1000;

    public int getRetentionDays() {
        return retentionDays;
    }

    public void setRetentionDays(int retentionDays) {
        this.retentionDays = retentionDays;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public long getBatchIntervalMs() {
        return batchIntervalMs;
    }

    public void setBatchIntervalMs(long batchIntervalMs) {
        this.batchIntervalMs = batchIntervalMs;
    }

    public int getMaxBatchesPerRun() {
        return maxBatchesPerRun;
    }

    public void setMaxBatchesPerRun(int maxBatchesPerRun) {
        this.maxBatchesPerRun = maxBatchesPerRun;
    }
}
