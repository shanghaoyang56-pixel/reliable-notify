package com.reliable.notify.scheduler.job;

import com.reliable.notify.common.vo.RemindScanResult;
import com.reliable.notify.scheduler.service.remind.RemindService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 到期提醒的定时扫描。扫描逻辑在 RemindService 里，这里只负责按时触发
 */
@Component
@Slf4j
public class RemindScanJob {

    @Resource
    private RemindService remindService;

    /**
     * 每天 notify.remind.cron 指定的时间跑一次，默认 9 点。
     * 也可以随时用 POST /admin/remind/scan 手动触发，不用等到点
     */
    @Scheduled(cron = "${notify.remind.cron:0 0 9 * * *}")
    public void scan() {
        try {
            RemindScanResult result = remindService.scan();
            if (result.circuitOpen()) {
                log.warn("[scan][定时提醒扫描提前结束：接入服务的熔断器打开了，没提交成功的留到下一轮。{}]", result);
            } else {
                log.info("[scan][定时提醒扫描完成：{}]", result);
            }
        } catch (Exception ex) {
            // 后台任务：任何异常都不能让调度线程死掉。
            // 这一天漏掉的提醒节点，下一次扫描时会被补上（见 RemindServiceImpl 里找提醒节点的逻辑）
            log.error("[scan][本轮提醒扫描失败]", ex);
        }
    }
}
