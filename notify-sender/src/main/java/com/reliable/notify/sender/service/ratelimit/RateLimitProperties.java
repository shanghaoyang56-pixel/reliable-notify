package com.reliable.notify.sender.service.ratelimit;

import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.framework.config.DynamicConfig;
import lombok.Data;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;

/**
 * 渠道限流的配置：保存「当前生效的一份」，由 Nacos 配置中心下发，运行时会变。
 *
 * 读：各个 get 方法返回的都是同一份完整配置里的值。刷新是把整份配置换掉（见 {@link DynamicConfig}），不会读到改了一半的状态。
 * 改：在 Nacos 里改 notify-sender.yaml 的 notify.rate-limit 一节，所有实例自动生效。
 * 各个 set 方法只给单元测试用：测试里没有 Nacos，又要按用例改规则
 */
@Component
public class RateLimitProperties extends DynamicConfig<RateLimitProperties.Config> {

    public RateLimitProperties(Environment environment) {
        super("notify.rate-limit", Config.class, Config.DEFAULT, RateLimitProperties::validate, environment);
    }

    /**
     * 只有默认值，不读环境里的配置。单元测试里用，再用各个 set 方法按用例改
     */
    public static RateLimitProperties withDefaults() {
        return new RateLimitProperties(emptyEnvironment());
    }

    /**
     * 总开关。关掉之后所有渠道都不限流，压测时用来对比「限流前 / 限流后」
     */
    public boolean isEnabled() {
        return current().enabled();
    }

    public void setEnabled(boolean enabled) {
        replace(current().withEnabled(enabled));
    }

    /**
     * 被限流的消息隔多久重新投递（毫秒）。这是第一次被推迟后的等待时间，之后每再推迟一次翻倍
     */
    public long getDeferDelayMs() {
        return current().deferDelayMs();
    }

    public void setDeferDelayMs(long deferDelayMs) {
        replace(current().withDeferDelayMs(deferDelayMs));
    }

    /**
     * 被限流的消息最长等多久再重新投递（毫秒），等待时间翻倍到这里就不再涨
     */
    public long getDeferMaxMs() {
        return current().deferMaxMs();
    }

    public void setDeferMaxMs(long deferMaxMs) {
        replace(current().withDeferMaxMs(deferMaxMs));
    }

    /**
     * 每个渠道一条规则。没有配置规则的渠道不限流
     */
    public Map<Channel, Rule> getRules() {
        return current().rules();
    }

    public void setRules(Map<Channel, Rule> rules) {
        replace(current().withRules(rules));
    }

    /**
     * 绑定之后的校验，规则和原来 PUT /admin/rate-limit/config 的参数校验一致。
     * 不合法的配置不会生效：启动时就有的话服务启动失败，运行时改出来的话各个实例继续用上一份
     */
    private static void validate(Config config) {
        config.rules().forEach((channel, rule) -> {
            // 某一项没写时是 0（例如只写了 interval-ms），同样会被这里拦下来
            if (rule.getRate() < 1) {
                throw new IllegalArgumentException(
                        "notify.rate-limit.rules." + channel + ".rate 不能小于 1，现在是 " + rule.getRate());
            }
            if (rule.getIntervalMs() < 100) {
                throw new IllegalArgumentException(
                        "notify.rate-limit.rules." + channel + ".interval-ms 不能小于 100，现在是 " + rule.getIntervalMs());
            }
        });
    }

    /**
     * 一份完整的配置，不可变。
     *
     * 前三项带 @DefaultValue：Nacos 里的配置可以只写其中几项，没写的用默认值。
     * rules 是个对象，注解给不了默认值，在构造方法里补：一条都没写时用默认的规则表；写了就以写的为准，整个替换
     * （所以想取消某个渠道的限流，把它从 rules 里删掉就行）
     */
    public record Config(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("1000") long deferDelayMs,
            @DefaultValue("30000") long deferMaxMs,
            Map<Channel, Rule> rules) {

        /**
         * 一项都没配时的默认值，和单体版 application.yml 里的默认值一样。
         * docker/nacos/config/notify-sender.yaml 里也写着一份同样的值，有单元测试比对这两处（DefaultConfigConsistencyTest）
         */
        public static final Config DEFAULT = new Config(true, 1000, 30000, defaultRules());

        public Config {
            if (rules == null) {
                rules = DEFAULT.rules();
            }
            // EnumMap 按枚举的顺序遍历，接口返回和日志里渠道的顺序是固定的。改成不可修改的：生效之后没人能往里加减规则
            rules = Collections.unmodifiableMap(rules.isEmpty() ? new EnumMap<>(Channel.class) : new EnumMap<>(rules));
        }

        public Config withEnabled(boolean value) {
            return new Config(value, deferDelayMs, deferMaxMs, rules);
        }

        public Config withDeferDelayMs(long value) {
            return new Config(enabled, value, deferMaxMs, rules);
        }

        public Config withDeferMaxMs(long value) {
            return new Config(enabled, deferDelayMs, value, rules);
        }

        public Config withRules(Map<Channel, Rule> value) {
            return new Config(enabled, deferDelayMs, deferMaxMs, value);
        }

        private static Map<Channel, Rule> defaultRules() {
            Map<Channel, Rule> rules = new EnumMap<>(Channel.class);
            rules.put(Channel.EMAIL, rule(50, 1000));
            rules.put(Channel.SMS, rule(20, 1000));
            return rules;
        }

        private static Rule rule(long rate, long intervalMs) {
            Rule rule = new Rule();
            rule.setRate(rate);
            rule.setIntervalMs(intervalMs);
            return rule;
        }
    }

    /**
     * 一个渠道的限流规则：intervalMs 毫秒内最多调用渠道 rate 次。
     * 放进配置里的规则对象不要再改：配置本身是不可变的，靠的是这一条约定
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
