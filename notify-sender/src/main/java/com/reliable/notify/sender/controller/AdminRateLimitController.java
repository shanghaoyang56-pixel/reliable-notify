package com.reliable.notify.sender.controller;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.RateLimitConfigVO;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.EnumMap;
import java.util.Map;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 渠道限流的运行时配置。不用重启应用就能调限流值或者关掉限流，方便演示「拿不到令牌 → 推迟 → 到点重发」和做压测对比
 */
@Tag(name = "管理：渠道限流")
@RestController
@RequestMapping("/admin/rate-limit")
@Slf4j
public class AdminRateLimitController {

    @Resource
    private RateLimitProperties properties;

    @GetMapping("/config")
    @Operation(summary = "查看渠道限流的配置")
    public CommonResult<RateLimitConfigVO> getConfig() {
        return success(currentConfig());
    }

    @PutMapping("/config")
    @Operation(summary = "修改渠道限流的配置",
            description = "立即生效，不用重启应用。提交的是一份完整配置：enabled 和 rules 都会被替换，没出现在 rules 里的渠道不限流。"
                    + "限流额度存在 Redis 里，改一次对所有实例都生效")
    public CommonResult<RateLimitConfigVO> updateConfig(@Valid @RequestBody RateLimitConfigVO reqVO) {
        Map<Channel, RateLimitProperties.Rule> rules = new EnumMap<>(Channel.class);
        if (reqVO.getRules() != null) {
            reqVO.getRules().forEach((channel, ruleVO) -> {
                // 值写成 null 等于「这个渠道不限流」
                if (ruleVO == null) {
                    return;
                }
                RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
                rule.setRate(ruleVO.getRate());
                rule.setIntervalMs(ruleVO.getIntervalMs());
                rules.put(channel, rule);
            });
        }
        properties.setEnabled(reqVO.getEnabled());
        properties.setRules(rules);
        log.info("[updateConfig][渠道限流配置已修改：{}]", reqVO);
        return success(currentConfig());
    }

    private RateLimitConfigVO currentConfig() {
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
        return config;
    }
}
