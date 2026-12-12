package com.reliable.notify.api.service.outbox;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Outbox 转发器：定时把 outbox 表里 NEW 状态的消息投递到 RocketMQ。
 *
 * 它只认 outbox 表，所以正常提交的消息和人工补偿的消息走的是同一条投递链路
 */
@Component
@ConditionalOnProperty(name = "notify.outbox.enabled", havingValue = "true", matchIfMissing = true)
@Slf4j
public class OutboxRelay {

    @Resource
    private OutboxService outboxService;

    /**
     * fixedDelay：上一轮结束后再等 N 毫秒才开始下一轮，堆积时不会多轮叠在一起
     */
    @Scheduled(fixedDelayString = "${notify.outbox.scan-interval-ms:500}")
    public void relay() {
        try {
            int sent = outboxService.relayBatch();
            if (sent > 0) {
                log.info("[relay][本轮投递 {} 条]", sent);
            }
        } catch (Exception ex) {
            // 转发器是后台任务：任何异常都不能让调度线程死掉，记日志后下一轮继续
            log.error("[relay][本轮转发失败，下一轮重试]", ex);
        }
    }
}
