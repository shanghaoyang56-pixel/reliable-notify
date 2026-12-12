package com.reliable.notify.sender.framework.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.cloud.context.environment.EnvironmentChangeEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.AbstractEnvironment;
import org.springframework.core.env.Environment;
import org.springframework.core.NestedExceptionUtils;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * 一份可以在运行时整体替换的配置。发送服务的渠道限流、夜间屏蔽、mock 短信配置用的是它，这三项由 Nacos 配置中心下发。
 *
 * 启动时从环境里绑定一份，和 {@code @ConfigurationProperties} 用的是同一个 Binder，所以来源也一样：Nacos 上的 notify-sender.yaml、
 * 环境变量、启动参数都能提供，没写的项用默认值。之后 Nacos 里的配置变了，Spring Cloud 会发出 EnvironmentChangeEvent，
 * 这里重新绑定一份新的，校验通过后把「当前生效的配置」整个换成这一份。所有实例都会收到变更，各自刷新
 *
 * 没有在 Bean 上直接用 {@code @ConfigurationProperties} 让 Spring Cloud 原地重绑，原因有两个：
 * 1. 原地重绑是逐个字段改的，正好在这时读配置的线程会拿到新旧混合的值；
 * 2. 配置中心里的内容不经过接口那样的参数校验，写错了（时间格式不对之类）会绑到一半失败，Bean 上留下的是一份改了一半的配置。
 * 这里的做法是先绑出一份新的、校验完，再整体替换：不合法的配置不会生效，继续用上一份，并在日志里打一条错误。
 * 只替换一个引用，所以读配置的线程拿到的永远是一份完整、一致的配置
 *
 * @param <T> 配置的类型，不可变的 record
 */
public abstract class DynamicConfig<T> {

    private static final Logger log = LoggerFactory.getLogger(DynamicConfig.class);

    /**
     * 这份配置在环境里的前缀，例如 notify.rate-limit
     */
    private final String prefix;

    private final Class<T> type;

    /**
     * 环境里一项都没配时用的默认值
     */
    private final T defaults;

    /**
     * 绑定之后要过的校验，不合法就抛异常。规则和原来 PUT 接口的参数校验一致
     */
    private final Consumer<T> validator;

    private final Binder binder;

    /**
     * 当前生效的一份配置。每次刷新整体换成新的一份；T 不可变，生效之后没人能改它
     */
    private volatile T current;

    /**
     * @param validator 绑定之后的校验，见 {@link #validator}
     */
    protected DynamicConfig(String prefix, Class<T> type, T defaults, Consumer<T> validator, Environment environment) {
        this.prefix = prefix;
        this.type = type;
        this.defaults = defaults;
        this.validator = validator;
        this.binder = Binder.get(environment);
        this.current = bind();
        // 启动时的配置不合法就直接启动失败，和 @ConfigurationProperties 写错了同一个待遇，不等运行起来才发现
        validator.accept(current);
    }

    /**
     * 一个不带任何属性源的环境：从它里面绑定出来的永远是默认值。
     * 给各个配置类的 withDefaults() 用，那是只在没有 Spring 的单元测试里才走的构造方式
     */
    protected static Environment emptyEnvironment() {
        return new AbstractEnvironment() {
        };
    }

    /**
     * 当前生效的一份配置
     */
    protected final T current() {
        return current;
    }

    /**
     * 把当前生效的配置整个换成另一份
     */
    protected final void replace(T config) {
        current = Objects.requireNonNull(config);
    }

    /**
     * 环境变了。只有自己这一节下面的键变了才重新读，别的配置变了（例如改了日志级别）不用动
     */
    @EventListener
    public void onEnvironmentChange(EnvironmentChangeEvent event) {
        if (event.getKeys().stream().anyMatch(this::underPrefix)) {
            refresh();
        }
    }

    /**
     * 重新读一遍配置：绑定、校验，通过了才替换。
     *
     * @return true 表示换上了新的一份；false 表示新配置不合法，当前生效的还是原来那一份
     */
    public synchronized boolean refresh() {
        T fresh;
        try {
            fresh = bind();
            validator.accept(fresh);
        } catch (RuntimeException ex) {
            // 配置中心上的内容谁都能改，改错了不能让服务跟着出问题：保留上一份，把原因打出来
            log.error("[refresh][{} 的配置不合法，继续用上一份：{}。原因：{}]", prefix, current,
                    NestedExceptionUtils.getMostSpecificCause(ex).getMessage());
            return false;
        }
        T previous = current;
        current = fresh;
        if (!fresh.equals(previous)) {
            log.info("[refresh][{} 的配置已更新：{}]", prefix, fresh);
        }
        return true;
    }

    private boolean underPrefix(String key) {
        return key.equals(prefix) || key.startsWith(prefix + ".");
    }

    /**
     * 从环境里绑定一份。环境里一项都没有时返回默认值
     */
    private T bind() {
        return binder.bind(prefix, Bindable.of(type)).orElse(defaults);
    }
}
