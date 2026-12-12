package com.reliable.notify.e2e.nacos;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.RateLimitConfigVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.e2e.ComposeTestBase;
import com.reliable.notify.test.cluster.ServiceProcess;
import com.reliable.notify.test.cluster.ServiceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 配置中心的动态刷新：起 2 个发送服务实例，在 Nacos 上改渠道限流配置，断言两个实例都生效。
 *
 * 顺带验证了注册中心这一半：第二个实例启动后注册到 Nacos 上，两个实例在同一个消费组里各分到一部分队列。
 * 配置刷新的机制本身（绑定、校验、整体替换）不连 Nacos，见 notify-sender 的 DynamicConfigTest；
 * 这里测的是「Nacos 真的把变更推下来、多个实例各自生效」这一段
 */
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class NacosDynamicConfigComposeTest extends ComposeTestBase {

    /**
     * 短信限流改成的值：每秒 2 条。默认是每秒 20 条，下面发 16 条：按旧规则一条都不会被推迟，按新规则大部分会被推迟
     */
    private static final long NEW_SMS_RATE = 2;

    /**
     * 按新规则推迟了一条消息时，发送服务打在应用日志里的那一行
     */
    private static final Pattern DEFERRED_BY_NEW_RULE =
            Pattern.compile("\\[defer\\].*渠道限流（每 1000 毫秒最多 " + NEW_SMS_RATE + " 条）");

    private static final ParameterizedTypeReference<CommonResult<RateLimitConfigVO>> RATE_LIMIT_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<Map<String, Integer>>> SMS_COUNTS_RESPONSE =
            new ParameterizedTypeReference<>() {
            };

    @Test
    void testRateLimitChangedInNacosReachesEverySenderInstance() throws Exception {
        ServiceProcess first = cluster.require(ServiceType.SENDER);

        // 1. 再起一个发送服务实例。它启动时把自己注册到 Nacos 上，所以 Nacos 上现在正好是这两个实例，登记的就是它们各自的端口
        ServiceProcess second = cluster.startExtra(ServiceType.SENDER, Map.of());
        nacos.awaitHealthyInstances("notify-sender", 2, Duration.ofSeconds(60));
        awaitConsumerStarted(second);
        assertEquals(Set.of("127.0.0.1:" + first.port(), "127.0.0.1:" + second.port()), nacos.healthyInstances("notify-sender"),
                "Nacos 上登记的应该是这两个发送服务实例");

        // 2. 先确认两个实例都在消费：发一批短信，每个实例的发送计数里都要有自己的那几条。
        //    发送计数是各实例记在各自内存里的，只能从这个实例自己的接口上看到
        Map<String, String> probe = sendSms("compose-nacos-probe", 8);
        await(() -> probe.values().stream().allMatch(this::isSuccess), Duration.ofSeconds(60),
                () -> "确认两个实例都在消费用的那批短信没有全部发出去：" + describe(probe));
        assertReconciled();
        assertEachInstanceSentSomethingOf(first, probe.keySet());
        assertEachInstanceSentSomethingOf(second, probe.keySet());

        // 3. 在 Nacos 上把短信限流从每秒 20 条改成每秒 2 条。
        //    setRateLimit 返回的条件是每一个在运行的实例报告的都是新值，所以走到这里两个实例都已经生效
        setRateLimit(true, NEW_SMS_RATE);
        assertEquals(NEW_SMS_RATE, smsRateOf(first), "第一个实例当前生效的短信限流");
        assertEquals(NEW_SMS_RATE, smsRateOf(second), "第二个实例当前生效的短信限流");

        // 4. 生效的不只是配置接口的返回值，限流的行为也变了：16 条短信挤在每秒 2 条的限额下，
        //    每个实例都按「每 1000 毫秒最多 2 条」这条新规则推迟过消息，最后全部发出去，没有一条被当成失败
        Map<String, String> batch = sendSms("compose-nacos-ratelimit", 16);
        await(() -> batch.values().stream().allMatch(this::isSuccess), Duration.ofSeconds(90),
                () -> "改了限流之后有短信在 90 秒内没有发出去：" + describe(batch));

        long deferredByFirst = first.countLogLines(DEFERRED_BY_NEW_RULE);
        long deferredBySecond = second.countLogLines(DEFERRED_BY_NEW_RULE);
        assertTrue(deferredByFirst >= 1, "第一个实例（端口 " + first.port() + "）应该按新规则推迟过消息。日志末尾：\n" + first.logTail());
        assertTrue(deferredBySecond >= 1, "第二个实例（端口 " + second.port() + "）应该按新规则推迟过消息。日志末尾：\n" + second.logTail());
        System.out.println("[nacos-config] 限流改成每秒 " + NEW_SMS_RATE + " 条之后：第一个实例推迟 " + deferredByFirst
                + " 次，第二个实例推迟 " + deferredBySecond + " 次");
        assertReconciled();
        assertEachInstanceSentSomethingOf(first, batch.keySet());
        assertEachInstanceSentSomethingOf(second, batch.keySet());

        // 5. 总开关也一样：在 Nacos 上关掉，两个实例都变成关
        setRateLimit(false, 20);
        assertEquals(false, rateLimitConfigOf(first).getEnabled(), "第一个实例的限流开关");
        assertEquals(false, rateLimitConfigOf(second).getEnabled(), "第二个实例的限流开关");
    }

    /**
     * 提交一批短信，每条一个接收人。
     *
     * @return 接收人 → requestId
     */
    private Map<String, String> sendSms(String bizKeyPrefix, int count) {
        // 号码是 138000 开头的测试号。后五位取自当前时间，两次运行之间不会撞在一起（撞上了会被频次去重拦下来）
        long seed = System.nanoTime() / 1_000_000 % 100000;
        Map<String, String> sent = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            String phone = String.format("138000%05d", (seed + i) % 100000);
            sent.put(phone, postSend(bizKeyPrefix, SMS_TEMPLATE, List.of(phone), PARAMS));
        }
        return sent;
    }

    private boolean isSuccess(String requestId) {
        return "SUCCESS".equals(statusOf(requestId));
    }

    private String statusOf(String requestId) {
        SendRecordTraceRespVO record = firstRecord(requestId);
        return record != null ? record.getStatus() : null;
    }

    private SendRecordTraceRespVO firstRecord(String requestId) {
        List<SendRecordTraceRespVO> records = getTrace(requestId).getRecords();
        return records.isEmpty() ? null : records.get(0);
    }

    /**
     * 形如 {SUCCESS=25, PENDING（渠道限流…）=5}
     */
    private String describe(Map<String, String> sent) {
        Map<String, Integer> statuses = new LinkedHashMap<>();
        sent.forEach((phone, requestId) -> {
            SendRecordTraceRespVO record = firstRecord(requestId);
            String status = record == null ? "还没有发送记录" : record.getStatus()
                    + (record.getFailReason() == null || record.getFailReason().isEmpty() ? "" : "（" + record.getFailReason() + "）");
            statuses.merge(status, 1, Integer::sum);
        });
        return statuses.toString();
    }

    private RateLimitConfigVO rateLimitConfigOf(ServiceProcess sender) {
        ResponseEntity<CommonResult<RateLimitConfigVO>> response = exchange(
                sender, HttpMethod.GET, "/admin/rate-limit/config", null, RATE_LIMIT_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "查询渠道限流配置失败：" + response.getBody());
        return response.getBody().getData();
    }

    /**
     * 这个实例当前生效的短信限流速率（条 / 秒）
     */
    private long smsRateOf(ServiceProcess sender) {
        RateLimitConfigVO.RuleVO sms = rateLimitConfigOf(sender).getRules().get(Channel.SMS);
        return sms.getRate();
    }

    /**
     * 这个实例至少发过这批短信里的一条
     */
    private void assertEachInstanceSentSomethingOf(ServiceProcess sender, Iterable<String> phones) throws IOException {
        ResponseEntity<CommonResult<Map<String, Integer>>> response = exchange(
                sender, HttpMethod.GET, "/admin/mock-sms/sent-counts", null, SMS_COUNTS_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "查询发送计数失败：" + response.getBody());
        Map<String, Integer> counts = response.getBody().getData();
        long sent = 0;
        for (String phone : phones) {
            sent += counts.getOrDefault(phone, 0);
        }
        assertTrue(sent >= 1, "发送服务（端口 " + sender.port() + "）应该消费过这批短信里的至少一条，它的发送计数：" + counts
                + "。日志末尾：\n" + sender.logTail());
    }
}
