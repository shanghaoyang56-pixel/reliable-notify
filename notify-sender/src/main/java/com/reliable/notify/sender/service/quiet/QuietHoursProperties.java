package com.reliable.notify.sender.service.quiet;

import com.reliable.notify.sender.framework.config.DynamicConfig;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.time.LocalTime;

/**
 * 夜间屏蔽的配置：保存「当前生效的一份」，由 Nacos 配置中心下发，运行时会变。
 *
 * 读：各个 get 方法返回的都是同一份完整配置里的值，刷新时整份换掉（见 {@link DynamicConfig}）。
 * 改：在 Nacos 里改 notify-sender.yaml 的 notify.quiet-hours 一节，所有实例自动生效。
 * 只影响修改之后处理到的消息：已经被推迟的消息仍然等到原来的时间再发。
 * 各个 set 方法只给单元测试用
 */
@Component
public class QuietHoursProperties extends DynamicConfig<QuietHoursProperties.Config> {

    public QuietHoursProperties(Environment environment) {
        super("notify.quiet-hours", Config.class, Config.DEFAULT, QuietHoursProperties::validate, environment);
    }

    /**
     * 只有默认值，不读环境里的配置。单元测试里用，再用各个 set 方法按用例改
     */
    public static QuietHoursProperties withDefaults() {
        return new QuietHoursProperties(emptyEnvironment());
    }

    /**
     * 总开关
     */
    public boolean isEnabled() {
        return current().enabled();
    }

    public void setEnabled(boolean enabled) {
        replace(current().withEnabled(enabled));
    }

    /**
     * 屏蔽时段的开始时间
     */
    public LocalTime getStart() {
        return current().start();
    }

    public void setStart(LocalTime start) {
        replace(current().withStart(start));
    }

    /**
     * 屏蔽时段的结束时间。可以比开始时间早，例如 22:00 到 08:00，表示跨过午夜的时段
     */
    public LocalTime getEnd() {
        return current().end();
    }

    public void setEnd(LocalTime end) {
        replace(current().withEnd(end));
    }

    /**
     * 绑定之后的校验，规则和原来 PUT /admin/quiet-hours/config 上的一致。
     * 只拦配置来源（Nacos、启动参数），不拦 set 方法：开始和结束相同的配置在计算上等于空时段，QuietHours 自己能处理，见 QuietHoursTest
     */
    private static void validate(Config config) {
        // 开始和结束相同等于一个空时段，多半是配置写错了
        if (config.start().equals(config.end())) {
            throw new IllegalArgumentException("notify.quiet-hours 的开始时间和结束时间不能相同，现在都是 " + config.start());
        }
    }

    /**
     * 一份完整的配置，不可变。每一项都带 @DefaultValue：Nacos 里的配置可以只写其中几项，没写的用默认值
     */
    public record Config(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("22:00") LocalTime start,
            @DefaultValue("08:00") LocalTime end) {

        /**
         * 一项都没配时的默认值，和单体版 application.yml 里的默认值一样。
         * docker/nacos/config/notify-sender.yaml 里也写着一份同样的值，有单元测试比对这两处（DefaultConfigConsistencyTest）
         */
        public static final Config DEFAULT = new Config(true, LocalTime.of(22, 0), LocalTime.of(8, 0));

        public Config withEnabled(boolean value) {
            return new Config(value, start, end);
        }

        public Config withStart(LocalTime value) {
            return new Config(enabled, value, end);
        }

        public Config withEnd(LocalTime value) {
            return new Config(enabled, start, value);
        }
    }
}
