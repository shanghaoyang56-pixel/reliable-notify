package com.reliable.notify.sender.service.outbox;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 发送服务的转发器：定时把 send_outbox 里 NEW 状态的消息投递到 RocketMQ。
 *
 * 推迟到以后的提醒（渠道限流、夜间屏蔽）、人工补偿、SENDING 超时重发，最后都走这里，
 * 和最初那条消息进的是同一个 Topic、被同一批消费者处理
 */
@Component
@ConditionalOnProperty(name = "notify.send-outbox.enabled", havingValue = "true", matchIfMissing = true)
@Slf4j
public class SendOutboxRelay {

    @Resource
    private SendOutboxService sendOutboxService;

    /**
     * fixedDelay：上一轮结束后再等 N 毫秒才开始下一轮，堆积时不会多轮叠在一起
     */
    @Scheduled(fixedDelayString = "${notify.send-outbox.scan-interval-ms:100}")
    public void relay() {
        try {
            int sent = sendOutboxService.relayBatch();
            if (sent > 0) {
                log.info("[relay][本轮重新投递 {} 条]", sent);
            }
        } catch (Exception ex) {
            // 后台任务：任何异常都不能让调度线程死掉，记日志后下一轮继续
            log.error("[relay][send_outbox 本轮转发失败，下一轮重试]", ex);
        }
    }
}
