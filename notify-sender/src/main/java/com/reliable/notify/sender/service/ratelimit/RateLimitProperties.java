package com.reliable.notify.sender.service.ratelimit;

import com.reliable.notify.common.Channel;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;

/**
 * 渠道限流的配置。启动时从 application.yml 读入，运行时可以通过 PUT /admin/rate-limit/config 修改
 */
@Component
@ConfigurationProperties(prefix = "notify.rate-limit")
public class RateLimitProperties {

    /**
     * 总开关。关掉之后所有渠道都不限流，压测时用来对比「限流前 / 限流后」
     */
    private volatile boolean enabled = true;

    /**
     * 被限流的消息隔多久重新投递（毫秒）。这是第一次被推迟后的等待时间，之后每再推迟一次翻倍
     */
    private volatile long deferDelayMs = 1000;

    /**
     * 被限流的消息最长等多久再重新投递（毫秒），等待时间翻倍到这里就不再涨
     */
    private volatile long deferMaxMs = 30000;

    /**
     * 每个渠道一条规则。没有配置规则的渠道不限流。
     * 字段是 volatile 的：运行时修改配置是「整张表换成一张新的」，读的线程拿到的一定是完整的一张表
     */
    private volatile Map<Channel, Rule> rules = new EnumMap<>(Channel.class);

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public long getDeferDelayMs() {
        return deferDelayMs;
    }

    public void setDeferDelayMs(long deferDelayMs) {
        this.deferDelayMs = deferDelayMs;
    }

    public long getDeferMaxMs() {
        return deferMaxMs;
    }

    public void setDeferMaxMs(long deferMaxMs) {
        this.deferMaxMs = deferMaxMs;
    }

    public Map<Channel, Rule> getRules() {
        return rules;
    }

    public void setRules(Map<Channel, Rule> rules) {
        // EnumMap 用 Map 做参数的构造方法不接受空 Map，而「所有渠道都不限流」时规则表就是空的
        Map<Channel, Rule> copy = rules.isEmpty() ? new EnumMap<>(Channel.class) : new EnumMap<>(rules);
        this.rules = Collections.unmodifiableMap(copy);
    }

    /**
     * 一个渠道的限流规则：intervalMs 毫秒内最多调用渠道 rate 次
     */
    @Data
    public static class Rule {

        /**
         * 每个时间窗口内最多发多少条
         */
        private long rate;

        /**
         * 时间窗口的长度，单位毫秒
         */
        private long intervalMs;
    }
}
