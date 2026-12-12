package com.reliable.notify.sender.framework.config;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.sender.channel.MockSmsProperties;
import com.reliable.notify.sender.service.quiet.QuietHoursProperties;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import com.reliable.notify.test.RepoRoot;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.cloud.context.environment.EnvironmentChangeEvent;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 「配置整体替换」这套机制：从环境里绑定、没写的项用默认值、配置变了之后刷新、不合法的配置不生效。
 *
 * 用的是真的三个配置类和真的 Spring Binder。环境是一个内存里的属性源，往里面放什么就相当于 Nacos 上写了什么，
 * 换掉它就相当于在控制台里发布了新配置。全程不连 Nacos，所以是确定性的。
 * Nacos 真的把变更推下来、多个实例各自生效，在 notify-e2e 的 NacosDynamicConfigComposeTest 里
 */
class DynamicConfigTest {

    private static final String NACOS = "nacos";

    private final ConfigurableEnvironment environment = new StandardEnvironment();

    // ====================================
    // 绑定
    // ====================================

    @Test
    void testNothingConfiguredGivesTheDefaults() {
        MockSmsProperties mockSms = new MockSmsProperties(environment);
        QuietHoursProperties quietHours = new QuietHoursProperties(environment);
        RateLimitProperties rateLimit = new RateLimitProperties(environment);

        assertEquals(50L, mockSms.getDelayMs());
        assertEquals(0.0, mockSms.getFailRate());
        assertEquals(MockSmsFailKind.RETRYABLE, mockSms.getFailKind());

        assertTrue(quietHours.isEnabled());
        assertEquals(LocalTime.of(22, 0), quietHours.getStart());
        assertEquals(LocalTime.of(8, 0), quietHours.getEnd());

        assertTrue(rateLimit.isEnabled());
        assertEquals(1000L, rateLimit.getDeferDelayMs());
        assertEquals(30000L, rateLimit.getDeferMaxMs());
        assertEquals(50L, rateLimit.getRules().get(Channel.EMAIL).getRate());
        assertEquals(20L, rateLimit.getRules().get(Channel.SMS).getRate());
    }

    @Test
    void testYamlPublishedToNacosBindsEveryItem() throws IOException {
        // compose 启动时发布到 Nacos 的就是 docker/nacos/config/notify-sender.yaml 这个文件。原样读进来绑定：
        // 文件里的键名、取值格式必须都能被服务正确读到
        publishDefaultConfigFile();

        MockSmsProperties mockSms = new MockSmsProperties(environment);
        QuietHoursProperties quietHours = new QuietHoursProperties(environment);
        RateLimitProperties rateLimit = new RateLimitProperties(environment);

        // 文件里写的和代码里的默认值是同一套：Nacos 里没有这份配置时服务用的就是代码里的默认值，两边不能走样
        assertEquals(MockSmsProperties.Config.DEFAULT, mockSms.current());
        assertEquals(QuietHoursProperties.Config.DEFAULT, quietHours.current());
        assertEquals(RateLimitProperties.Config.DEFAULT, rateLimit.current());
    }

    @Test
    void testItemsNotWrittenKeepTheirDefaults() {
        // 在控制台里只写了一项：其余各项不变，不会因为没写就变成 0、false、null
        publish(Map.of("notify.quiet-hours.enabled", "false"));

        QuietHoursProperties quietHours = new QuietHoursProperties(environment);

        assertFalse(quietHours.isEnabled());
        assertEquals(LocalTime.of(22, 0), quietHours.getStart());
        assertEquals(LocalTime.of(8, 0), quietHours.getEnd());
    }

    @Test
    void testRulesAreReplacedAsAWhole() {
        // Nacos 里只留短信一条规则：邮件的规则跟着没了，等于取消了邮件渠道的限流。
        // 这是单体版 PUT 接口的行为（提交的是一份完整配置），改由 Nacos 下发之后要保持
        publish(Map.of("notify.rate-limit.rules.SMS.rate", "5",
                "notify.rate-limit.rules.SMS.interval-ms", "2000"));

        RateLimitProperties rateLimit = new RateLimitProperties(environment);

        assertEquals(5L, rateLimit.getRules().get(Channel.SMS).getRate());
        assertEquals(2000L, rateLimit.getRules().get(Channel.SMS).getIntervalMs());
        assertNull(rateLimit.getRules().get(Channel.EMAIL));
        // rules 之外的各项还是默认值
        assertTrue(rateLimit.isEnabled());
        assertEquals(1000L, rateLimit.getDeferDelayMs());
    }

    @Test
    void testInvalidConfigFailsTheStartup() {
        // 启动时就带着一份不合法的配置：构造失败，服务起不来。和 @ConfigurationProperties 写错了同一个待遇
        publish(Map.of("notify.channel.mock-sms.fail-rate", "1.5"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> new MockSmsProperties(environment));

        assertEquals("notify.channel.mock-sms.fail-rate 要在 0.0 到 1.0 之间，现在是 1.5", ex.getMessage());
    }

    @Test
    void testUnparsableConfigFailsTheStartup() {
        publish(Map.of("notify.quiet-hours.start", "25:99"));

        // 格式不对的值在绑定这一步就失败，还轮不到校验
        assertThrows(BindException.class, () -> new QuietHoursProperties(environment));
    }

    @Test
    void testRuleBelowTheMinimumFailsTheStartup() {
        // 和原来 PUT 接口上的校验一致：rate 不能小于 1，intervalMs 不能小于 100
        publish(Map.of("notify.rate-limit.rules.SMS.rate", "0",
                "notify.rate-limit.rules.SMS.interval-ms", "1000"));
        IllegalArgumentException tooSmallRate = assertThrows(IllegalArgumentException.class,
                () -> new RateLimitProperties(environment));
        assertEquals("notify.rate-limit.rules.SMS.rate 不能小于 1，现在是 0", tooSmallRate.getMessage());

        publish(Map.of("notify.rate-limit.rules.SMS.rate", "20",
                "notify.rate-limit.rules.SMS.interval-ms", "99"));
        IllegalArgumentException tooShortWindow = assertThrows(IllegalArgumentException.class,
                () -> new RateLimitProperties(environment));
        assertEquals("notify.rate-limit.rules.SMS.interval-ms 不能小于 100，现在是 99", tooShortWindow.getMessage());
    }

    @Test
    void testEqualStartAndEndFailTheStartup() {
        // 开始和结束相同等于空时段，多半是写错了。原来 PUT 接口上也是拦下来的
        publish(Map.of("notify.quiet-hours.start", "08:00", "notify.quiet-hours.end", "08:00"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> new QuietHoursProperties(environment));
        assertEquals("notify.quiet-hours 的开始时间和结束时间不能相同，现在都是 08:00", ex.getMessage());
    }

    // ====================================
    // 刷新
    // ====================================

    @Test
    void testRefreshReplacesTheWholeConfig() {
        MockSmsProperties mockSms = new MockSmsProperties(environment);
        assertEquals(0.0, mockSms.getFailRate(), "还没发布任何配置，用的是默认值");

        // 控制台里发布了一份新配置，Nacos 推下来之后服务重新读一遍
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10",
                "notify.channel.mock-sms.fail-rate", "1.0",
                "notify.channel.mock-sms.fail-kind", "NON_RETRYABLE"));
        assertTrue(mockSms.refresh());

        assertEquals(10L, mockSms.getDelayMs());
        assertEquals(1.0, mockSms.getFailRate());
        assertEquals(MockSmsFailKind.NON_RETRYABLE, mockSms.getFailKind());
    }

    @Test
    void testInvalidConfigPublishedLaterKeepsThePreviousOne() {
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10"));
        MockSmsProperties mockSms = new MockSmsProperties(environment);

        // 运行中在控制台里改出了一个不合法的值：不生效，继续用上一份
        publish(Map.of("notify.channel.mock-sms.delay-ms", "-1"));
        assertFalse(mockSms.refresh());

        assertEquals(10L, mockSms.getDelayMs(), "不合法的配置没有生效，还是上一份的值");

        // 改回合法的值之后下一次发布恢复正常
        publish(Map.of("notify.channel.mock-sms.delay-ms", "20"));
        assertTrue(mockSms.refresh());
        assertEquals(20L, mockSms.getDelayMs());
    }

    @Test
    void testUnparsableConfigPublishedLaterKeepsThePreviousOne() {
        MockSmsProperties mockSms = new MockSmsProperties(environment);

        // 新配置里有一项读不出来：整份都不生效，不会出现「这项换了、那项没换」
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10",
                "notify.channel.mock-sms.fail-kind", "NO_SUCH_KIND"));
        assertFalse(mockSms.refresh());

        assertEquals(50L, mockSms.getDelayMs());
        assertEquals(MockSmsFailKind.RETRYABLE, mockSms.getFailKind());
    }

    @Test
    void testRemovedItemsGoBackToDefaults() {
        // 上一次发布里写了 delay-ms，这一次发布把它删了：这一项回到默认值，而不是停留在上一次的值
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10"));
        MockSmsProperties mockSms = new MockSmsProperties(environment);
        assertEquals(10L, mockSms.getDelayMs());

        publish(Map.of("notify.channel.mock-sms.fail-rate", "0.5"));
        assertTrue(mockSms.refresh());

        assertEquals(50L, mockSms.getDelayMs());
        assertEquals(0.5, mockSms.getFailRate());
    }

    // ====================================
    // 什么时候刷新
    // ====================================

    @Test
    void testEnvironmentChangeEventUnderOwnPrefixTriggersRefresh() {
        MockSmsProperties mockSms = new MockSmsProperties(environment);
        // Nacos 上已经是新值了，但还没收到变更通知
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10"));
        assertEquals(50L, mockSms.getDelayMs());

        // Nacos 推来变更，Spring Cloud 发出 EnvironmentChangeEvent，里面带着变了哪些键
        mockSms.onEnvironmentChange(new EnvironmentChangeEvent(Set.of("notify.channel.mock-sms.delay-ms")));

        assertEquals(10L, mockSms.getDelayMs());
    }

    @Test
    void testChangesToOtherConfigDoNotTriggerRefresh() {
        MockSmsProperties mockSms = new MockSmsProperties(environment);
        publish(Map.of("notify.channel.mock-sms.delay-ms", "10"));

        // 别的配置变了（这里是夜间屏蔽的开关，日志级别之类也一样），和这份配置无关，不重新读
        mockSms.onEnvironmentChange(new EnvironmentChangeEvent(Set.of("notify.quiet-hours.enabled", "logging.level.root")));

        assertEquals(50L, mockSms.getDelayMs(), "变的不是自己这一节，没有重新读");
    }

    // ====================================
    // 辅助方法
    // ====================================

    /**
     * 把一份配置放到环境的最前面，相当于 Nacos 上下发的内容。再次调用就是「发布了一份新配置」，旧的内容被整个换掉
     */
    private void publish(Map<String, Object> content) {
        publish(new MapPropertySource(NACOS, content));
    }

    private void publish(PropertySource<?> source) {
        MutablePropertySources sources = environment.getPropertySources();
        if (sources.contains(NACOS)) {
            sources.replace(NACOS, source);
        } else {
            sources.addFirst(source);
        }
    }

    /**
     * 把 docker/nacos/config/notify-sender.yaml 解析成属性源发布上去，和 Nacos 把这份配置下发给服务时是一样的内容
     */
    private void publishDefaultConfigFile() throws IOException {
        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                .load(NACOS, new FileSystemResource(RepoRoot.path("docker/nacos/config/notify-sender.yaml")));
        assertFalse(sources.isEmpty(), "没读到 docker/nacos/config/notify-sender.yaml 里的内容");
        for (PropertySource<?> source : sources) {
            publish(source);
        }
    }
}
