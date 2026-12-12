package com.reliable.notify.sender.job;

import com.reliable.notify.sender.service.record.SendRecordService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import com.reliable.notify.sender.job.StaleSendingRecordJob;

/**
 * SENDING 超时检查。
 *
 * 消费者把记录改成 SENDING 之后、改回结果之前进程崩溃，这条记录就会一直停在 SENDING：
 * RocketMQ 虽然会重新投递那条消息，但消费者看到 SENDING 会跳过它，所以需要一个定时任务来兜底。
 * 超过一定时间还没有结果的 SENDING 记录，重置为 PENDING 并重新投递。
 * 如果原来那次其实已经发成功了，这里会再发一次。极小概率的重复，换来的是记录不会永远卡住
 */
@Component
@Slf4j
public class StaleSendingRecordJob {

    @Resource
    private SendRecordService sendRecordService;

    @Value("${notify.send-record.stale-sending-minutes}")
    private int staleSendingMinutes;

    @Scheduled(fixedDelayString = "${notify.send-record.stale-check-interval-ms:60000}")
    public void resetStaleSending() {
        try {
            int reset = sendRecordService.resetStaleSending(staleSendingMinutes);
            if (reset > 0) {
                log.warn("[resetStaleSending][发现 {} 条 SENDING 超过 {} 分钟没有结果，已重置并重新投递]", reset, staleSendingMinutes);
            }
        } catch (Exception ex) {
            // 后台任务：任何异常都不能让调度线程死掉
            log.error("[resetStaleSending][本轮检查失败，下一轮重试]", ex);
        }
    }
}
