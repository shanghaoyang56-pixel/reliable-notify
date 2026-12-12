package com.reliable.notify.sender.service;

import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.service.dedup.DedupTicket;
import com.reliable.notify.sender.service.dedup.FrequencyDeduper;
import com.reliable.notify.sender.service.ratelimit.ChannelRateLimiter;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.SingleServerConfig;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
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
 * 例如「第 4 条必须被拦下」，脚本一错就不成立。
 *
 * 频次去重的用例把时钟换成了可以拨动的（见 useAdjustableClock），窗口边界靠拨时钟来验证，不用真的等上几分钟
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
    /**
     * 应用自己的时钟。用例里会把它换成可以拨动的，用完再换回来
     */
    @Resource
    private Clock realClock;

    private AdjustableClock clock;

    @BeforeEach
    void useAdjustableClock() {
        clock = new AdjustableClock(Instant.parse("2026-01-01T00:00:00Z"));
        ReflectionTestUtils.setField(frequencyDeduper, "clock", clock);
    }

    @AfterEach
    void restoreDefaults() {
        ReflectionTestUtils.setField(frequencyDeduper, "clock", realClock);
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
            DedupTicket ticket = frequencyDeduper.reserve(smsTemplate().getCode(), smsTemplate().getDedupRule(), "13800000000", 1L);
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
    // 频次去重：上限
    // ====================================

    @Test
    void testDedupBlocksAfterMaxCount() {
        Template template = smsTemplate();
        String phone = "13800000001";

        for (long recordId = 101; recordId <= 103; recordId++) {
            assertTrue(reserve(template, phone, recordId), "第 " + (recordId - 100) + " 条应该放行");
        }
        DedupTicket blocked = frequencyDeduper.reserve(template.getCode(), template.getDedupRule(), phone, 104L);
        assertFalse(blocked.allowed(), "第 4 条应该被拦下");
        assertTrue(blocked.reason().contains("最多发 " + SMS_MAX_COUNT + " 条"), blocked.reason());

        // 名额 = 窗口内的成员数，集合里就是占掉名额的那三条发送记录。被拦下的那条不在里面
        assertEquals(Set.of("101", "102", "103"), countedIds(phone));
        // 集合有过期时间，而且不会比窗口还长：窗口里最新的那条记录出了窗口，整个集合也就该没了
        long remain = remainMillis(phone);
        assertTrue(remain > 0 && remain <= 24 * 60 * 60 * 1000L, "集合的剩余过期时间应该在窗口长度之内，实际 " + remain);

        // 另一个手机号有自己的名额
        assertTrue(reserve(template, "13800000002", 201L));
        assertEquals(Set.of("201"), countedIds("13800000002"));
    }

    // ====================================
    // 频次去重：滑动窗口
    // ====================================

    @Test
    void testDedupWindowSlidesInsteadOfFlipping() {
        // 规则：10 分钟内最多 3 条
        Template template = templateWithRule(10, 3);
        String phone = "13800000008";

        // 0 分、5 分、5 分 01 秒各发一条，10 分钟内的 3 个名额用完
        assertTrue(reserve(template, phone, 101L));
        clock.advance(Duration.ofMinutes(5));
        assertTrue(reserve(template, phone, 102L));
        clock.advance(Duration.ofSeconds(1));
        assertTrue(reserve(template, phone, 103L));
        // 6 分：第 4 条被拦
        clock.advance(Duration.ofSeconds(59));
        assertFalse(reserve(template, phone, 104L), "窗口内已经有 3 条");

        // 9 分 59 秒：第 1 条还没满 10 分钟，仍然被拦。
        // 后面几条一直在刷新集合的过期时间，但第 1 条不会因此一直留着：决定它在不在窗口里的是它自己的时间
        clock.advance(Duration.ofMinutes(3).plusSeconds(59));
        assertFalse(reserve(template, phone, 104L), "第 1 条还不满 10 分钟");

        // 10 分 00 秒 001 毫秒：第 1 条单独出了窗口，让出一个名额。不用等整个窗口一起翻页
        clock.advance(Duration.ofSeconds(1).plusMillis(1));
        assertTrue(reserve(template, phone, 104L), "第 1 条满 10 分钟了，应该让出一个名额");
        assertEquals(Set.of("102", "103", "104"), countedIds(phone), "另外两条还在窗口里");
        assertFalse(reserve(template, phone, 105L), "只让出了一个名额，第 5 条仍然被拦");

        // 15 分 01 秒 001 毫秒：第 2 条、第 3 条都出了窗口，第 4 条（10 分 00 秒发的）还在
        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        assertTrue(reserve(template, phone, 105L));
        assertTrue(reserve(template, phone, 106L));
        assertFalse(reserve(template, phone, 107L));
        assertEquals(Set.of("104", "105", "106"), countedIds(phone));
    }

    @Test
    void testDedupNeverAllowsMoreThanMaxInAnyWindow() {
        // 把「T 分钟内最多 N 次」这句话直接写成断言：不管怎么挑时间发，
        // 以任何一条被放行的发送为终点、往前数 T 分钟，这段里被放行的都不会超过 N 条。
        // 固定窗口做不到这一点：上一个窗口的末尾发满 N 条、下一个窗口的开头再发满 N 条，两分钟内就是 2N 条。
        // 发送时间用固定种子产生，每次跑的序列都一样
        Template template = templateWithRule(10, 3);
        String phone = "13800000009";
        long windowMillis = 10 * 60_000L;
        Random random = new Random(20261210L);

        List<Long> allowedAt = new ArrayList<>();
        int blocked = 0;
        for (long recordId = 1000; recordId < 1200; recordId++) {
            // 每隔 0 ~ 59 秒发一次，一共 200 次，跨约一个半小时
            clock.advance(Duration.ofMillis(random.nextInt(60_000)));
            if (reserve(template, phone, recordId)) {
                allowedAt.add(clock.millis());
            } else {
                blocked++;
            }
        }

        assertTrue(blocked > 0, "200 次里应该有被拦下的");
        assertTrue(allowedAt.size() > SMS_MAX_COUNT, "跨了多个窗口，放行的应该不止一批");
        for (int i = 0; i < allowedAt.size(); i++) {
            long end = allowedAt.get(i);
            int inWindow = 0;
            for (long sentAt : allowedAt) {
                if (sentAt > end - windowMillis && sentAt <= end) {
                    inWindow++;
                }
            }
            assertTrue(inWindow <= SMS_MAX_COUNT,
                    "往前数 10 分钟，这段里放行了 " + inWindow + " 条，超过了上限 " + SMS_MAX_COUNT);
        }
        assertTrue(countedIds(phone).size() <= SMS_MAX_COUNT, "集合里只剩还在窗口内的记录");
    }

    // ====================================
    // 频次去重：同一条记录只计一次
    // ====================================

    @Test
    void testDedupCountsTheSameRecordOnlyOnce() {
        // 同一条发送记录重试、被重新投递多少次，在这个窗口里都只占一个名额
        Template template = templateWithRule(10, 3);
        String phone = "13800000003";

        assertTrue(reserve(template, phone, 301L));
        // 9 分钟后这条记录重试：放行，不占新的名额，占名额的时间更新成现在
        clock.advance(Duration.ofMinutes(9));
        assertTrue(reserve(template, phone, 301L));
        assertEquals(Set.of("301"), countedIds(phone), "重试了，名额仍然只有 1 个");

        // 名额没有被重试用掉：还能再发 2 条别的记录，第 4 条才被拦
        assertTrue(reserve(template, phone, 302L));
        assertTrue(reserve(template, phone, 303L));
        assertFalse(reserve(template, phone, 304L));
        assertEquals(Set.of("301", "302", "303"), countedIds(phone));

        // 10 分 01 秒：301 第一次占名额是 0 分，但它实际发出去是 9 分，名额按最近一次发送算，还在窗口里
        clock.advance(Duration.ofMinutes(1).plusSeconds(1));
        assertFalse(reserve(template, phone, 304L), "301 的名额还在窗口里");
        assertEquals(Set.of("301", "302", "303"), countedIds(phone));
    }

    @Test
    void testDedupCountsTheSameRecordOnceEvenIfTheFirstSendNeverCameBack() {
        // 发送途中消费者崩溃：名额没人归还。超时任务重置之后这条记录被重新投递，
        // 再来占名额时不能又占一个，不然一条通知会吃掉两个名额
        Template template = templateWithRule(10, 3);
        String phone = "13800000004";

        assertTrue(reserve(template, phone, 401L));
        clock.advance(Duration.ofMinutes(1));
        assertTrue(reserve(template, phone, 401L), "同一条记录重新投递，应该直接放行");
        assertEquals(Set.of("401"), countedIds(phone));
        assertTrue(reserve(template, phone, 402L));
        assertTrue(reserve(template, phone, 403L));
        assertFalse(reserve(template, phone, 404L));
    }

    // ====================================
    // 频次去重：归还名额
    // ====================================

    @Test
    void testDedupReleasesSlotAndReleaseIsIdempotent() {
        Template template = templateWithRule(10, 3);
        String phone = "13800000005";

        DedupTicket ticket = frequencyDeduper.reserve(template.getCode(), template.getDedupRule(), phone, 501L);
        assertEquals(Set.of("501"), countedIds(phone));

        // 发送失败，归还名额
        ticket.release();
        assertEquals(Set.of(), countedIds(phone));
        // 重复归还没有效果
        ticket.release();
        assertEquals(Set.of(), countedIds(phone));

        // 名额还回去之后又能发
        assertTrue(reserve(template, phone, 501L));
    }

    @Test
    void testDedupReleaseDoesNotResurrectExpiredCollection() {
        Template template = templateWithRule(10, 3);
        String phone = "13800000006";
        DedupTicket ticket = frequencyDeduper.reserve(template.getCode(), template.getDedupRule(), phone, 601L);

        // 窗口早就过了。这时再归还不应该把集合重新建出来：一个没有过期时间的集合会一直留在 Redis 里
        clock.advance(Duration.ofMinutes(30));
        redissonClient.getBucket(DEDUP_KEY_PREFIX + phone).delete();
        ticket.release();

        assertEquals(Set.of(), countedIds(phone));
        assertFalse(redissonClient.getBucket(DEDUP_KEY_PREFIX + phone).isExists(), "归还之后不应该留下集合");
    }

    // ====================================
    // 频次去重：并发
    // ====================================

    @Test
    void testDedupIsAtomicUnderConcurrency() throws Exception {
        // 20 个线程同时给同一个手机号下 20 条不同的发送记录占名额：恰好只有 3 条能占到。
        // 「数窗口内的名额」和「加入集合」如果不是在同一段脚本里，两个线程会同时看到「还没到上限」然后都放行
        Template template = smsTemplate();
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
                    return frequencyDeduper.reserve(template.getCode(), template.getDedupRule(), phone, id).allowed();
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
        Template email = new Template();
        email.setCode("PATENT_FEE_DUE_EMAIL");
        DedupTicket pass = frequencyDeduper.reserve(email.getCode(), email.getDedupRule(), "zhangsan@example.com", 1L);
        assertTrue(pass.allowed());
        // 没占到名额的票，归还时什么都不做
        assertDoesNotThrow(pass::release);

        // 规则写坏了：宁可多发，也不能因为一条错误的规则把通知全拦下
        Template broken = smsTemplate();
        broken.setDedupRule("not a json");
        assertTrue(reserve(broken, "13800000010", 1L));
        broken.setDedupRule("{\"windowMinutes\":10,\"maxCount\":0}");
        assertTrue(reserve(broken, "13800000010", 1L));
    }

    // ====================================
    // 辅助方法
    // ====================================

    /**
     * 可以拨动的时钟。只在测试里用
     */
    private static final class AdjustableClock extends Clock {

        private Instant instant;

        private AdjustableClock(Instant start) {
            this.instant = start;
        }

        /**
         * 把时间往前拨 length
         */
        private void advance(Duration length) {
            instant = instant.plus(length);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }

    private static Template smsTemplate() {
        return templateWithRule(1440, SMS_MAX_COUNT);
    }

    private static Template templateWithRule(int windowMinutes, int maxCount) {
        Template template = new Template();
        template.setCode("PATENT_FEE_DUE_SMS");
        template.setDedupRule("{\"windowMinutes\":" + windowMinutes + ",\"maxCount\":" + maxCount + "}");
        return template;
    }

    /**
     * 频次去重只用到模板的编码和它的频次规则。单体时这两个值是从模板表的行里读的；
     * 现在它们在消息体里（提交时放进去的模板快照），和模板表没关系了，所以这里用一个最小的载体
     */
    private static final class Template {
        private String code;
        private String dedupRule;

        String getCode() {
            return code;
        }

        void setCode(String code) {
            this.code = code;
        }

        String getDedupRule() {
            return dedupRule;
        }

        void setDedupRule(String dedupRule) {
            this.dedupRule = dedupRule;
        }
    }

    /**
     * @return 这次发送有没有被放行
     */
    private boolean reserve(Template template, String phone, Long recordId) {
        return frequencyDeduper.reserve(template.getCode(), template.getDedupRule(), phone, recordId).allowed();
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
        Collection<String> ids = redissonClient.<String>getScoredSortedSet(DEDUP_KEY_PREFIX + phone, StringCodec.INSTANCE)
                .readAll();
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
