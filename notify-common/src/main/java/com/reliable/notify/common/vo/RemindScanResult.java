package com.reliable.notify.common.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import java.time.LocalDate;

/**
 * 一次提醒扫描的统计
 *
 * @param date         按哪一天判断「还有几天到期」
 * @param lockAcquired 这次扫描有没有拿到分布式锁。没跳过又没拿到锁，说明 Redis 不可用，是没加锁扫的
 * @param skipped      true 表示另一个实例正在扫描，这一轮什么都没做
 * @param scanned      检查了多少条年费记录
 * @param created      这次新生成了多少条通知请求
 * @param duplicated   有多少次是「这个提醒节点已经提醒过」，被 biz_key 唯一索引挡掉的
 * @param failed       有多少条通知请求生成失败
 * @param circuitOpen  true 表示扫到一半接入服务的熔断器打开了，这一轮提前结束，后面的年费记录这一轮没有处理。
 *                     没提交成功的提醒留到下一轮扫描再生成，不会漏
 */
@Schema(description = "一次提醒扫描的统计")
public record RemindScanResult(LocalDate date, boolean lockAcquired, boolean skipped,
                               int scanned, int created, int duplicated, int failed, boolean circuitOpen) {
}
