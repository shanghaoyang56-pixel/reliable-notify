package com.reliable.notify.sender.channel;

import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.sender.framework.config.DynamicConfig;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * mock 短信渠道的配置：保存「当前生效的一份」，由 Nacos 配置中心下发，运行时会变。
 *
 * 改：在 Nacos 里改 notify-sender.yaml 的 notify.channel.mock-sms 一节，所有实例自动生效。
 * 方便演示「失败 → 重试 → 死信 → 补偿」时，不用重启应用就能调失败率。
 * 各个 set 方法只给单元测试用
 */
@Component
public class MockSmsProperties extends DynamicConfig<MockSmsProperties.Config> {

    public MockSmsProperties(Environment environment) {
        super("notify.channel.mock-sms", Config.class, Config.DEFAULT, MockSmsProperties::validate, environment);
    }

    /**
     * 只有默认值，不读环境里的配置。单元测试里用，再用各个 set 方法按用例改
     */
    public static MockSmsProperties withDefaults() {
        return new MockSmsProperties(emptyEnvironment());
    }

    /**
     * 模拟供应商的处理耗时，单位毫秒
     */
    public long getDelayMs() {
        return current().delayMs();
    }

    public void setDelayMs(long delayMs) {
        replace(current().withDelayMs(delayMs));
    }

    /**
     * 失败率，0.0 ~ 1.0
     */
    public double getFailRate() {
        return current().failRate();
    }

    public void setFailRate(double failRate) {
        replace(current().withFailRate(failRate));
    }

    /**
     * 失败时模拟哪种错误
     */
    public MockSmsFailKind getFailKind() {
        return current().failKind();
    }

    public void setFailKind(MockSmsFailKind failKind) {
        replace(current().withFailKind(failKind));
    }

    /**
     * 绑定之后的校验，规则和原来 PUT /admin/mock-sms/config 的参数校验一致。
     * 不合法的配置不会生效：启动时就有的话服务启动失败，运行时改出来的话各个实例继续用上一份
     */
    private static void validate(Config config) {
        if (config.delayMs() < 0 || config.delayMs() > 60000) {
            throw new IllegalArgumentException("notify.channel.mock-sms.delay-ms 要在 0 到 60000 之间，现在是 " + config.delayMs());
        }
        if (config.failRate() < 0 || config.failRate() > 1) {
            throw new IllegalArgumentException("notify.channel.mock-sms.fail-rate 要在 0.0 到 1.0 之间，现在是 " + config.failRate());
        }
    }

    /**
     * 一份完整的配置，不可变。
     *
     * 前两项带 @DefaultValue：Nacos 里的配置可以只写其中几项，没写的用默认值。
     * failKind 是枚举，注解给不了默认值，在构造方法里补
     */
    public record Config(
            @DefaultValue("50") long delayMs,
            @DefaultValue("0.0") double failRate,
            MockSmsFailKind failKind) {

        /**
         * 一项都没配时的默认值，和单体版 application.yml 里的默认值一样。
         * docker/nacos/config/notify-sender.yaml 里也写着一份同样的值，有单元测试比对这两处（DefaultConfigConsistencyTest）
         */
        public static final Config DEFAULT = new Config(50, 0.0, MockSmsFailKind.RETRYABLE);

        public Config {
            if (failKind == null) {
                failKind = DEFAULT.failKind();
            }
        }

        public Config withDelayMs(long value) {
            return new Config(value, failRate, failKind);
        }

        public Config withFailRate(double value) {
            return new Config(delayMs, value, failKind);
        }

        public Config withFailKind(MockSmsFailKind value) {
            return new Config(delayMs, failRate, value);
        }
    }
}
