package com.reliable.notify.sender.service.ratelimit;

import com.reliable.notify.common.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 被限流后「等多久再重投」的计算。不碰 Redis，只算数。
 *
 * 把随机源换成确定的值（setRandom），边界就是确定性的：不靠抽样、不靠运气，
 * 每次跑都能验证「最小是多少、最大是多少、到不了哪里」
 */
class ChannelRateLimiterTest {

    private RateLimitProperties properties;
    private ChannelRateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        // 默认配置：第 1 次等 1 秒，每再推迟一次翻一倍，涨到 30 秒为止
        properties = RateLimitProperties.withDefaults();
        rateLimiter = new ChannelRateLimiter();
        ReflectionTestUtils.setField(rateLimiter, "properties", properties);
    }

    @Test
    void testLowerBoundIsTheBaseDelay() {
        // 随机源永远取 0：等待时间正好是基准值
        rateLimiter.setRandom(bound -> 0L);

        long[] expectedByTimesDeferred = {1000, 2000, 4000, 8000, 16000, 30000, 30000};
        for (int i = 0; i < expectedByTimesDeferred.length; i++) {
            assertEquals(expectedByTimesDeferred[i], rateLimiter.nextDeferDelayMs(i + 1), "第 " + (i + 1) + " 次推迟");
        }
    }

    @Test
    void testUpperBoundNeverReachesTwiceTheBase() {
        // 随机源永远取它能取到的最大值（bound - 1）：等待时间是基准值的 2 倍减 1，永远到不了 2 倍
        rateLimiter.setRandom(bound -> bound - 1);

        long[] expectedByTimesDeferred = {1999, 3999, 7999, 15999, 31999, 59999, 59999};
        for (int i = 0; i < expectedByTimesDeferred.length; i++) {
            assertEquals(expectedByTimesDeferred[i], rateLimiter.nextDeferDelayMs(i + 1), "第 " + (i + 1) + " 次推迟");
        }
    }

    @Test
    void testRandomSourceIsBoundedByTheBaseDelay() {
        // 传给随机源的上界就是基准值本身，所以随机源不可能给出让结果达到 2 倍的数
        List<Long> bounds = new ArrayList<>();
        rateLimiter.setRandom(bound -> {
            bounds.add(bound);
            return 0L;
        });

        rateLimiter.nextDeferDelayMs(3);

        assertEquals(List.of(4000L), bounds);
    }

    @Test
    void testExtremeTimesDeferredDoNotOverflow() {
        rateLimiter.setRandom(bound -> 0L);

        // 推迟次数很大：一直按上限等，位移量封顶，不会溢出成负数
        assertEquals(30000L, rateLimiter.nextDeferDelayMs(40));
        assertEquals(30000L, rateLimiter.nextDeferDelayMs(Integer.MAX_VALUE));
        // 推迟次数还没记上（0 或负数）：按第 1 次算
        assertEquals(1000L, rateLimiter.nextDeferDelayMs(0));
        assertEquals(1000L, rateLimiter.nextDeferDelayMs(-3));
    }

    @Test
    void testZeroWhenStartingDelayIsNotPositive() {
        // 起始时间配成 0 或负数：不等待，也不会因为上界不合法而抛异常
        rateLimiter.setRandom(bound -> bound - 1);

        properties.setDeferDelayMs(0);
        assertEquals(0L, rateLimiter.nextDeferDelayMs(1));

        properties.setDeferDelayMs(-5);
        assertEquals(0L, rateLimiter.nextDeferDelayMs(5));
    }

    @Test
    void testCapNeverFallsBelowStartingDelay() {
        // 上限配得比起始时间还小：以起始时间为准，不然算出来的上界会是 0 或负数
        properties.setDeferDelayMs(5000);
        properties.setDeferMaxMs(1000);
        rateLimiter.setRandom(bound -> bound - 1);

        assertEquals(9999L, rateLimiter.nextDeferDelayMs(1));
        assertEquals(9999L, rateLimiter.nextDeferDelayMs(10));
    }

    @Test
    void testDescribeRule() {
        // 新建出来的配置带的是默认规则表（短信每秒 20 条、邮件每秒 50 条）。先清空，看没有规则的渠道
        properties.setRules(Map.of());
        assertNull(rateLimiter.describeRule(Channel.SMS), "没有配置规则的渠道");

        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(20);
        rule.setIntervalMs(1000);
        properties.setRules(Map.of(Channel.SMS, rule));

        assertEquals("每 1000 毫秒最多 20 条", rateLimiter.describeRule(Channel.SMS));
    }

    @Test
    void batchUsesTwentySlotsPerSecondInsteadOfRetryingAllAtOnce() {
        rateLimiter.setRandom(bound -> 0);
        for (int i = 0; i < 580; i++) {
            assertEquals(1000, rateLimiter.nextDeferDelayMs(1));
            assertEquals(1000 + 50L * i, rateLimiter.schedule(Channel.SMS, 1, 0));
        }
        assertEquals(30000, rateLimiter.schedule(Channel.SMS, 1, 0));
        rateLimiter.setRandom(bound -> bound - 1);
        assertEquals(59999, rateLimiter.schedule(Channel.SMS, 1, 0));
        assertEquals(1000, rateLimiter.schedule(Channel.SMS, 8, 60000));
    }

    @Test
    void saturatedBacklogIsSpreadAtRandomSoALaterWaitCanBeShorter() {
        // 短信 1 条 / 分钟。之前已经有一次推迟把这个渠道的排程推到了 61 秒处
        RateLimitProperties.Rule onePerMinute = new RateLimitProperties.Rule();
        onePerMinute.setRate(1);
        onePerMinute.setIntervalMs(60_000);
        properties.setRules(Map.of(Channel.SMS, onePerMinute));
        rateLimiter.schedule(Channel.SMS, 1, 0);

        // 现在有两接连着被推迟的消息：配额排到了 30 秒上限之外。两次都是「上限 + 随机量」
        rateLimiter.setRandom(bound -> bound - 1);
        long first = rateLimiter.schedule(Channel.SMS, 1, 10_000);
        rateLimiter.setRandom(bound -> 0);
        long second = rateLimiter.schedule(Channel.SMS, 1, 10_050);

        assertEquals(59999, first);
        // 随机量是为了不让积压的消息都挤在同一刻回来，代价是后一次推迟可能比前一次等得短。
        // 「越等越久」是指数退避才有的性质，这里没有：调用方和测试都不能依赖它
        assertEquals(30000, second);
    }

    @Test
    void concurrentReservationsAreDistinctAndChannelsAreIndependent() {
        long[] slots = java.util.stream.IntStream.range(0, 200).parallel()
                .mapToLong(i -> rateLimiter.schedule(Channel.SMS, 1, 0)).sorted().toArray();
        for (int i = 0; i < slots.length; i++) {
            assertEquals(1000 + 50L * i, slots[i]);
        }
        assertEquals(1000, rateLimiter.schedule(Channel.EMAIL, 1, 0));
        assertEquals(1020, rateLimiter.schedule(Channel.EMAIL, 1, 0));
        RateLimitProperties.Rule changed = new RateLimitProperties.Rule();
        changed.setRate(5);
        changed.setIntervalMs(1000);
        properties.setRules(Map.of(Channel.SMS, changed));
        assertEquals(1000, rateLimiter.schedule(Channel.SMS, 1, 0));
        assertEquals(1200, rateLimiter.schedule(Channel.SMS, 1, 0));
    }

    @Test
    void switchRestoresExponentialBackoff() {
        ReflectionTestUtils.setField(rateLimiter, "pacedRetry", false);
        rateLimiter.setRandom(bound -> 0);
        assertEquals(4000, rateLimiter.schedule(Channel.SMS, 3, 0));
    }

    @Test
    void compareBacklogWithSecondPrecisionAndFixedSeed() {
        int baseline = drainSeconds(false);
        int paced = drainSeconds(true);
        System.out.printf("Simulated seconds: baseline=%d paced=%d%n", baseline, paced);
        org.junit.jupiter.api.Assertions.assertTrue(paced < baseline);
    }

    // 理想化单实例，按整秒补充配额，忽略数据库和 MQ 处理耗时。
    private int drainSeconds(boolean paced) {
        ReflectionTestUtils.setField(rateLimiter, "pacedRetry", paced);
        java.util.Random random = new java.util.Random(42);
        rateLimiter.setRandom(random::nextLong);
        record Retry(int second, int attempt, int id) {}
        var queue = new java.util.PriorityQueue<>(java.util.Comparator.comparingInt(Retry::second)
                .thenComparingInt(Retry::id));
        for (int i = 0; i < 1400; i++) {
            queue.add(new Retry(0, 1, i));
        }
        int second = 0;
        int remaining = 20;
        while (!queue.isEmpty()) {
            Retry item = queue.remove();
            if (item.second() != second) {
                second = item.second();
                remaining = 20;
            }
            if (remaining-- <= 0) {
                long delay = rateLimiter.schedule(Channel.SMS, item.attempt(), second * 1000L);
                queue.add(new Retry(second + Math.max(1, (int) (delay / 1000)), item.attempt() + 1, item.id()));
            }
        }
        return second + 1;
    }
}
