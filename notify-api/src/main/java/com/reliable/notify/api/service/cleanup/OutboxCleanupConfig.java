package com.reliable.notify.api.service.cleanup;

import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 接入服务的过期数据清理：只清 outbox_message（已投递成功、并且过了保留期的那些）。
 *
 * 什么时候跑由定时服务决定：它到点后调内部接口，这里收到通知后在自己的线程里删。
 * 单体时这一段在定时服务里，一次删接入服务和发送服务两边的表；拆分后定时服务的账号碰不到这些表，
 * 所以改成「定时服务负责触发，各个服务删自己的表」
 */
@Configuration
public class OutboxCleanupConfig {

    @Bean
    public RetentionCleanupWorker outboxRetentionCleanupWorker(OutboxBatchDeleter deleter) {
        return new RetentionCleanupWorker("接入服务", List.of(
                new RetentionCleanupWorker.Table("outbox_message", deleter::deleteSentBefore)));
    }
}
