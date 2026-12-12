package com.reliable.notify.scheduler.framework.config;

import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.reliable.notify.scheduler.service.internal.NotifyApiGateway;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 定时服务调用接入服务时的熔断规则（Sentinel 的降级规则）。
 *
 * 每个调用一条规则，含义相同：同一固定 30 秒统计窗口内失败达到 5 次，熔断器打开 30 秒。打开期间调用不再发出去，直接快速失败 * （见 NotifyApiGateway 上的 @SentinelResource）。30 秒之后放一个请求过去试探：成功了就恢复，失败了再打开 30 秒。
 *
 * 为什么要熔断：提醒扫描是在定时线程里一条一条调接入服务的。接入服务卡住（进程还在，但一直不响应）的时候，
 * 每次调用都要等到超时；一轮扫描有成千上万条提醒的话，这个线程就被占住几分钟到几个小时，别的定时任务也排在后面。
 * 有了熔断，最坏情况是等满 5 次超时，然后这一轮立刻结束，剩下的留到下一轮。
 *
 * 没提交成功的提醒不会丢：下一轮扫描到同一条年费记录时还会生成，重复的由接入服务那边的 biz_key 唯一索引挡住。
 *
 * 规则写在代码里，启动时加载一次。线上的做法一般是在 Sentinel 控制台或者配置中心里维护规则、推送到各个实例，
 * 这里是本地项目，没有部署控制台，所以不依赖它
 */
@Component
public class NotifyApiCircuitBreakerRules {

    /**
     * 多少毫秒内的失败算在一起
     */
    static final int STAT_INTERVAL_MS = 30_000;

    /**
     * 上面这段时间里失败达到这么多次，熔断器打开
     */
    static final int FAILURE_COUNT = 5;

    /**
     * 熔断器打开多少秒之后放一个请求过去试探
     */
    static final int TIME_WINDOW_SECONDS = 30;

    @PostConstruct
    void loadRules() {
        DegradeRuleManager.loadRules(List.of(
                rule(NotifyApiGateway.TEMPLATES_RESOURCE),
                rule(NotifyApiGateway.SEND_RESOURCE)));
    }

    static DegradeRule rule(String resource) {
        return rule(resource, TIME_WINDOW_SECONDS);
    }

    /**
     * 和 {@link #rule(String)} 相同，只是试探间隔可以换。给测试用：等 30 秒太慢
     */
    static DegradeRule rule(String resource, int timeWindowSeconds) {
        DegradeRule rule = new DegradeRule(resource);
        // 按失败次数熔断。不用「慢调用比例」：接入服务卡住时调用确实是慢的，但按次数更直观，超时和连不上也都算失败
        rule.setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT);
        // Sentinel 的判断是「失败次数大于 count 才熔断」，count 写 5 的话要到第 6 次失败才打开。
        // 这里要的是「第 FAILURE_COUNT 次失败就熔断」，所以阈值减 1（NotifyApiCircuitBreakerTest 里有对应用例）
        rule.setCount(FAILURE_COUNT - 1);
        rule.setStatIntervalMs(STAT_INTERVAL_MS);
        // 调用总数还不到这个数时不熔断，不然「一共调了 1 次、失败了 1 次」也会把熔断器打开
        rule.setMinRequestAmount(FAILURE_COUNT);
        rule.setTimeWindow(timeWindowSeconds);
        return rule;
    }
}
