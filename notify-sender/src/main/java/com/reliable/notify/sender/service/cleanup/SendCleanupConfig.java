package com.reliable.notify.sender.service.cleanup;

import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 发送服务的过期数据清理：清 send_record_log（状态变更日志）和 send_outbox（已投递成功的重新投递消息）。
 *
 * send_record 不删：每条通知的最终状态在这里，查链路时主体还得在，只是很老的记录查不到逐次的状态变更了。
 * 什么时候跑由定时服务决定（它到点后调内部接口），这里只管删自己的表
 */
@Configuration
public class SendCleanupConfig {

    @Bean
    public RetentionCleanupWorker sendRetentionCleanupWorker(SendBatchDeleter deleter) {
        return new RetentionCleanupWorker("发送服务", List.of(
                new RetentionCleanupWorker.Table("send_record_log", deleter::deleteLogsBefore),
                new RetentionCleanupWorker.Table("send_outbox", deleter::deleteSentSendOutboxBefore)));
    }
}
