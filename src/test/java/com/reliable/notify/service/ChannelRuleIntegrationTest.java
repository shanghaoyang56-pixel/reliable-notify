package com.reliable.notify.service;

import com.reliable.notify.IntegrationTestBase;
import com.reliable.notify.channel.Channel;
import com.reliable.notify.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.service.dedup.DedupTicket;
import com.reliable.notify.service.dedup.FrequencyDeduper;
import com.reliable.notify.service.ratelimit.ChannelRateLimiter;
import com.reliable.notify.service.ratelimit.RateLimitProperties;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.SingleServerConfig;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 渠道限流和频次去重 + 真实 Redis 的集成测试。
 *
 * 这两组规则平时报错时会「放行」，所以只看「最后发没发出去」是测不出脚本写错的：
 * 脚本一报错就被当成 Redis 不可用，用例照样通过。这里的断言都要求规则真的起作用，
 * 例如「第 4 条必须被拦下」，脚本一错就不成立
 */
@Tag("mysql")
// 只用到 Redis：把后台任务关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
class ChannelRuleIntegrationTest extends IntegrationTestBase {

    /**
     * 短信模板的规则：同一个手机号 24 小时内最多发 3 条
     */
    private static final int SMS_MAX_COUNT = 3;

    /**
     * FrequencyDeduper 里计数集合的 key 格式
     */
    private static final String DEDUP_KEY_PREFIX = "notify:dedup:PATENT_FEE_DUE_SMS:";

    @Resource
    private ChannelRateLimiter rateLimiter;
    @Resource
    private FrequencyDeduper frequencyDeduper;
    @Resource
    private RateLimitProperties rateLimitProperties;
    @Resource
    private RedissonClient redissonClient;

    @AfterEach
    void restoreRateLimit() {
        // 恢复成和 application.yml 一样的值，不影响同一个应用上下文里的其他用例
        rateLimitProperties.setEnabled(true);
        Map<Channel, RateLimitProperties.Rule> rules = new EnumMap<>(Channel.class);
        rules.put(Channel.EMAIL, rule(50, 1000));
        rules.put(Channel.SMS, rule(20, 1000));
        rateLimitProperties.setRules(rules);
    }

    // ====================================
    // 渠道限流
    // ====================================

    @Test
    void testLimiterAllowsRateThenRejectsUntilWindowPasses() throws Exception {
        setSmsRule(3, 1000);

        // 一个窗口内最多放行 3 条
        for (int i = 1; i <= 3; i++) {
            assertTrue(rateLimiter.tryAcquire(Channel.SMS), "第 " + i + " 条应该拿到令牌");
        }
        assertFalse(rateLimiter.tryAcquire(Channel.SMS), "第 4 条应该被限流");

        // 窗口过去之后令牌恢复
        await(() -> rateLimiter.tryAcquire(Channel.SMS), Duration.ofSeconds(10), "窗口过去之后应该又能拿到令牌");
    }

    @Test
    void testLimiterReplacesStaleConfigInRedis() {
        setSmsRule(3, 1000);
        assertTrue(rateLimiter.tryAcquire(Channel.SMS));

        // Redis 里已经有配置了。规则改成 1 条 / 分钟，新规则要覆盖进去。
        // trySetRate 遇到已有配置是不写入的，这一条验证的就是「不一致时显式覆盖」那段逻辑
        setSmsRule(1, 60_000);
        assertTrue(rateLimiter.tryAcquire(Channel.SMS), "换成新规则后，第一条应该放行");
        assertFalse(rateLimiter.tryAcquire(Channel.SMS), "新规则是 1 条 / 分钟，第二条应该被限流");
        assertEquals(1L, redissonClient.getRateLimiter("notify:rate-limiter:SMS").getConfig().getRate().longValue(),
                "Redis 里应该是新规则");
    }

    @Test
    void testLimiterRewritesConfigAfterRedisDataLoss() {
        setSmsRule(1, 60_000);
        assertTrue(rateLimiter.tryAcquire(Channel.SMS));

        // 模拟 Redis 重启：配置没了，但限流器本地还记着「配置已经写过」
        redissonClient.getKeys().flushdb();

        // 重新写入配置后照常限流。不能因为报了个「配置不存在」就一直放行
        assertTrue(rateLimiter.tryAcquire(Channel.SMS), "配置丢了之后应该重新写入，并取到第一个令牌");
        assertFalse(rateLimiter.tryAcquire(Channel.SMS), "重新写入配置之后，第二条仍然应该被限流");
    }

    @Test
    void testLimiterDoesNothingWhenDisabledOrNoRule() {
        rateLimitProperties.setEnabled(false);
        for (int i = 0; i < 30; i++) {
            assertTrue(rateLimiter.tryAcquire(Channel.SMS), "总开关关掉后不应该限流");
        }

        rateLimitProperties.setEnabled(true);
        rateLimitProperties.setRules(Map.of());
        for (int i = 0; i < 30; i++) {
            assertTrue(rateLimiter.tryAcquire(Channel.SMS), "没有配置规则的渠道不应该限流");
        }
    }

    @Test
    void testRedissonTimeoutIsShort() {
        // Redisson 默认超时 3 秒、重试 3 次：Redis 卡死时一次调用要等十几秒才报错，消费线程会被它堵住。
        // 这里必须是我们调短之后的值
        SingleServerConfig server = redissonClient.getConfig().useSingleServer();

        assertEquals(500, server.getTimeout(), "响应超时（毫秒）");
        assertEquals(1, server.getRetryAttempts(), "重试次数");
        assertEquals(200, server.getRetryInterval(), "重试间隔（毫秒）");
        assertEquals(2000, server.getConnectTimeout(), "连接超时（毫秒）");
    }

    @Test
    void testRedisDownMeansSendAnywayAndDoesNotStall() throws Exception {
        String containerId = REDIS.getContainerId();
        REDIS.getDockerClient().pauseContainerCmd(containerId).exec();
        long begin = System.nanoTime();
        try {
            // Redis 卡住不响应：限流放行，频次去重也放行。不能因为它们自己出故障让通知发不出去
            assertTrue(rateLimiter.tryAcquire(Channel.SMS), "Redis 不可用的时候限流应该放行");
            DedupTicket ticket = frequencyDeduper.reserve(smsTemplate(), "13800000000", 1L);
            assertTrue(ticket.allowed(), "Redis 不可用的时候频次去重应该放行");
            // 没占到名额的票，归还时不应该再抛异常
            assertDoesNotThrow(ticket::release);
        } finally {
            // 不管断言过不过，都要把 Redis 恢复，否则后面的用例全部连不上
            REDIS.getDockerClient().unpauseContainerCmd(containerId).exec();
        }
        long elapsedMs = (System.nanoTime() - begin) / 1_000_000;
        // 三个操作，每个最多「超时 500 毫秒 × 2 次 + 间隔 200 毫秒」≈ 1.2 秒。
        // 默认配置下这里是三四十秒；上限放到 10 秒，给机器负载留余量
        assertTrue(elapsedMs < 10_000, "Redis 卡死时应该在几秒内放行，实际用了 " + elapsedMs + " 毫秒");
        System.out.println("[redisdown] Redis 卡死时 3 次调用共放行耗时 " + elapsedMs + " 毫秒");

        await(this::redisResponds, Duration.ofSeconds(15), "Redis 恢复之后应该能重新连上");
    }

    // ====================================
    // 频次去重
    // ====================================

    @Test
    void testDedupBlocksAfterMaxCount() {
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000001";

        List<DedupTicket> tickets = new ArrayList<>();
        for (long recordId = 101; recordId <= 103; recordId++) {
            DedupTicket ticket = frequencyDeduper.reserve(template, phone, recordId);
            assertTrue(ticket.allowed(), "第 " + (recordId - 100) + " 条应该放行");
            tickets.add(ticket);
        }
        DedupTicket blocked = frequencyDeduper.reserve(template, phone, 104L);
        assertFalse(blocked.allowed(), "第 4 条应该被拦下");
        assertTrue(blocked.reason().contains("最多发 " + SMS_MAX_COUNT + " 条"), blocked.reason());

        // 名额 = 集合大小，集合里就是占掉名额的那三条发送记录。被拦下的那条不在里面
        assertEquals(Set.of("101", "102", "103"), countedIds(phone));
        // 过期时间设上了。没设的话这个接收人过了窗口还是永远发不出消息
        assertTrue(remainMillis(phone) > 0, "计数集合应该有过期时间");

        // 另一个手机号有自己的名额
        assertTrue(frequencyDeduper.reserve(template, "13800000002", 201L).allowed());
        assertEquals(Set.of("201"), countedIds("13800000002"));
    }

    @Test
    void testDedupCountsTheSameRecordOnlyOnce() {
        // 同一条发送记录重试、被重新投递多少次，在这个窗口里都只占一个名额
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000003";

        for (int i = 1; i <= 5; i++) {
            assertTrue(frequencyDeduper.reserve(template, phone, 301L).allowed(), "同一条记录第 " + i + " 次占名额都应该放行");
        }
        assertEquals(Set.of("301"), countedIds(phone), "重试了多次，名额只占 1 个");

        // 名额没有被重试用掉：还能再发 2 条别的记录，第 4 条才被拦
        assertTrue(frequencyDeduper.reserve(template, phone, 302L).allowed());
        assertTrue(frequencyDeduper.reserve(template, phone, 303L).allowed());
        assertFalse(frequencyDeduper.reserve(template, phone, 304L).allowed());
        assertEquals(Set.of("301", "302", "303"), countedIds(phone));
    }

    @Test
    void testDedupCountsTheSameRecordOnceEvenIfTheFirstSendNeverCameBack() {
        // 发送途中消费者崩溃：名额没人归还。超时任务重置之后这条记录被重新投递，
        // 再来占名额时不能又占一个，不然一条通知会吃掉两个名额
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000004";

        assertTrue(frequencyDeduper.reserve(template, phone, 401L).allowed());
        assertTrue(frequencyDeduper.reserve(template, phone, 401L).allowed(), "同一条记录重新投递，应该直接放行");
        assertEquals(Set.of("401"), countedIds(phone));
    }

    @Test
    void testDedupReleasesSlotAndReleaseIsIdempotent() {
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000005";

        DedupTicket ticket = frequencyDeduper.reserve(template, phone, 501L);
        assertEquals(Set.of("501"), countedIds(phone));

        // 发送失败，归还名额
        ticket.release();
        assertEquals(Set.of(), countedIds(phone));
        // 重复归还没有效果
        ticket.release();
        assertEquals(Set.of(), countedIds(phone));

        // 名额还回去之后又能发
        assertTrue(frequencyDeduper.reserve(template, phone, 501L).allowed());
    }

    @Test
    void testDedupReleaseDoesNotResurrectExpiredCollection() {
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000006";
        DedupTicket ticket = frequencyDeduper.reserve(template, phone, 601L);

        // 窗口已经结束，集合过期了。这时再归还不应该把集合重新建出来：
        // 一个没有过期时间的空集合会一直留在 Redis 里
        redissonClient.getBucket(DEDUP_KEY_PREFIX + phone).delete();
        ticket.release();

        assertEquals(Set.of(), countedIds(phone));
    }

    @Test
    void testDedupIsAtomicUnderConcurrency() throws Exception {
        // 20 个线程同时给同一个手机号下 20 条不同的发送记录占名额：恰好只有 3 条能占到。
        // 如果「加入集合」和「数大小」不是原子的，会有多于 3 个线程都看到「还没到上限」
        NotifyTemplateDO template = smsTemplate();
        String phone = "13800000007";
        int threadCount = 20;
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (long recordId = 701; recordId < 701 + threadCount; recordId++) {
                long id = recordId;
                futures.add(executor.submit((Callable<Boolean>) () -> {
                    barrier.await();
                    return frequencyDeduper.reserve(template, phone, id).allowed();
                }));
            }
            int allowed = 0;
            for (Future<Boolean> future : futures) {
                if (future.get()) {
                    allowed++;
                }
            }
            assertEquals(SMS_MAX_COUNT, allowed, "同时抢占时放行的条数应该正好等于上限");
            assertEquals(SMS_MAX_COUNT, countedIds(phone).size());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testDedupIgnoresMissingOrInvalidRule() {
        // 邮件模板没有配规则：不去重
        NotifyTemplateDO email = new NotifyTemplateDO();
        email.setCode("PATENT_FEE_DUE_EMAIL");
        DedupTicket pass = frequencyDeduper.reserve(email, "zhangsan@example.com", 1L);
        assertTrue(pass.allowed());
        // 没占到名额的票，归还时什么都不做
        assertDoesNotThrow(pass::release);

        // 规则写坏了：宁可多发，也不能因为一条错误的规则把通知全拦下
        NotifyTemplateDO broken = smsTemplate();
        broken.setDedupRule("not a json");
        assertTrue(frequencyDeduper.reserve(broken, "13800000008", 1L).allowed());
        broken.setDedupRule("{\"windowMinutes\":10,\"maxCount\":0}");
        assertTrue(frequencyDeduper.reserve(broken, "13800000008", 1L).allowed());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static NotifyTemplateDO smsTemplate() {
        NotifyTemplateDO template = new NotifyTemplateDO();
        template.setCode("PATENT_FEE_DUE_SMS");
        // 和 sql/02_init_data.sql 里短信模板的规则一致
        template.setDedupRule("{\"windowMinutes\":1440,\"maxCount\":3}");
        return template;
    }

    private static RateLimitProperties.Rule rule(long rate, long intervalMs) {
        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(rate);
        rule.setIntervalMs(intervalMs);
        return rule;
    }

    private void setSmsRule(long rate, long intervalMs) {
        rateLimitProperties.setRules(Map.of(Channel.SMS, rule(rate, intervalMs)));
    }

    /**
     * @return 这个手机号在窗口内占了名额的发送记录 ID
     */
    private Set<String> countedIds(String phone) {
        Set<String> ids = redissonClient.<String>getSet(DEDUP_KEY_PREFIX + phone, StringCodec.INSTANCE).readAll();
        return ids == null ? Set.of() : new HashSet<>(ids);
    }

    private long remainMillis(String phone) {
        return redissonClient.getBucket(DEDUP_KEY_PREFIX + phone).remainTimeToLive();
    }

    private boolean redisResponds() {
        try {
            redissonClient.getKeys().countExists("ping");
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    /**
     * 反复检查，直到条件成立；超时就带着说明失败
     */
    private static void await(BooleanSupplier condition, Duration timeout, String failureMessage) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail(failureMessage);
            }
            Thread.sleep(100);
        }
    }
}
