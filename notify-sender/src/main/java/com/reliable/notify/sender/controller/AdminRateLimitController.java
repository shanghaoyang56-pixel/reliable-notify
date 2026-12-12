package com.reliable.notify.sender.controller;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.RateLimitConfigVO;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.EnumMap;
import java.util.Map;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 渠道限流的配置查询。
 *
 * 配置本身由 Nacos 配置中心下发（notify-sender.yaml 的 notify.rate-limit 一节），在控制台里改了不用重启，
 * 所有实例自动生效，所以这里只有查询，没有修改接口。
 * 想马上看到「拿不到令牌 → 推迟 → 到点重发」，或者做压测的限流对比，在 Nacos 里把限流值调小或把总开关关掉就行
 */
@Tag(name = "管理：渠道限流")
@RestController
@RequestMapping("/admin/rate-limit")
public class AdminRateLimitController {

    @Resource
    private RateLimitProperties properties;

    @GetMapping("/config")
    @Operation(summary = "查看渠道限流当前生效的配置",
            description = "配置在 Nacos 里改（notify-sender.yaml 的 notify.rate-limit），这个接口返回的是这个实例当前生效的值。"
                    + "发到这个实例的请求可能被负载均衡分到任意一个实例上，要逐个确认时直接调各个实例自己的端口")
    public CommonResult<RateLimitConfigVO> getConfig() {
        RateLimitConfigVO config = new RateLimitConfigVO();
        config.setEnabled(properties.isEnabled());
        Map<Channel, RateLimitConfigVO.RuleVO> rules = new EnumMap<>(Channel.class);
        properties.getRules().forEach((channel, rule) -> {
            RateLimitConfigVO.RuleVO ruleVO = new RateLimitConfigVO.RuleVO();
            ruleVO.setRate(rule.getRate());
            ruleVO.setIntervalMs(rule.getIntervalMs());
            rules.put(channel, ruleVO);
        });
        config.setRules(rules);
        return success(config);
    }
}
