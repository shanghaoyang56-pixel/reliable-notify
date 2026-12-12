package com.reliable.notify.sender.service.ratelimit;

import com.reliable.notify.common.Channel;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RRateLimiter;
import org.redisson.api.RateLimiterConfig;
import org.redisson.api.RateType;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/**
 * 渠道限流：每个渠道一个 Redisson RRateLimiter，相当于一个所有应用实例共用的令牌桶。
 *
 * 拿不到令牌时这里只回答「现在不能发」。接下来怎么办由调用方决定：
 * 不在消费线程里等（等久了会被 Broker 认为消费卡住），也不当成发送失败（那会消耗 RocketMQ 的重试次数），
 * 而是把这条消息推迟一小段时间再投递，见 SendRecordTransitionService#deferForRateLimit
 */
@Component
@Slf4j
public class ChannelRateLimiter {

    @Value("${notify.paced-retry:true}")
    private boolean pacedRetry = true;

    // 每个实例只估算下次尝试时间。重投时仍须通过 Redis 的全局限流。
    private final Map<Channel, Cursor> cursors = new ConcurrentHashMap<>();

    private record Cursor(long rate, long interval, double nextMs) {}

    public long nextDeferDelayMs(Channel channel, int timesDeferred) {
        return schedule(channel, timesDeferred, System.nanoTime() / 1_000_000L);
    }

    long schedule(Channel channel, int timesDeferred, long nowMs) {
        RateLimitProperties.Rule rule = currentRule(channel);
        if (!pacedRetry || rule == null) {
            return nextDeferDelayMs(timesDeferred);
        }
        long start = properties.getDeferDelayMs();
        if (start <= 0) {
            return 0;
        }
        long cap = Math.max(start, properties.getDeferMaxMs());
        long rate = rule.getRate();
        long interval = rule.getIntervalMs();
        double step = (double) interval / rate;
        // 只在计算本地游标时串行，锁内不访问 Redis 或数据库。
        Cursor cursor = cursors.compute(channel, (key, old) -> {
            double earliest = (double) nowMs + start;
            double slot = old != null && old.rate == rate && old.interval == interval
                    ? Math.max(earliest, old.nextMs) : earliest;
            return new Cursor(rate, interval, Math.min(slot, (double) nowMs + cap) + step);
        });
        long delay = Math.round(cursor.nextMs - step - nowMs);
        // 超出排程范围的积压随机分散，避免所有消息在上限处同时回来。
        return delay >= cap ? cap + random.applyAsLong(cap) : delay;
    }

    private static final String KEY_PREFIX = "notify:rate-limiter:";

    /**
     * Redisson 在限流配置不存在时的报错原文
     */
    private static final String NOT_INITIALIZED = "RateLimiter is not initialized";

    @Resource
    private RedissonClient redissonClient;
    @Resource
    private RateLimitProperties properties;

    /**
     * 已经写进 Redis 的规则，避免每次取令牌都往 Redis 查一遍、写一遍配置
     */
    private final Map<Channel, RateLimitProperties.Rule> appliedRules = new ConcurrentHashMap<>();

    /**
     * 随机源：返回 [0, bound) 之间的一个数。平时用当前线程的 ThreadLocalRandom。
     * 抽成一个可以替换的变量，是为了让边界用例不靠运气：测试里把它换成「永远取 0」或「永远取最大值」，
     * 就能确定性地验证等待时间的上下界
     */
    private LongUnaryOperator random = bound -> ThreadLocalRandom.current().nextLong(bound);

    /**
     * @return true 表示拿到令牌，可以调用渠道；false 表示这个渠道现在发得太快
     */
    public boolean tryAcquire(Channel channel) {
        RateLimitProperties.Rule rule = currentRule(channel);
        if (rule == null) {
            return true;
        }
        try {
            return acquireOrReapply(rule, channel);
        } catch (RedisException ex) {
            // Redis 连不上：这一次放行，并把本地记的规则清掉，下次重新写入。
            // 限流是为了保护下游，不该因为它自己出故障让通知发不出去
            appliedRules.remove(channel);
            log.warn("[tryAcquire][Redis 不可用，渠道 {} 这一次不限流。原因: {}]", channel, ex.toString());
            return true;
        }
    }

    /**
     * 写进日志和 fail_reason 的说明，例如「每 1000 毫秒最多 20 条」。没有规则时返回 null
     */
    public String describeRule(Channel channel) {
        RateLimitProperties.Rule rule = currentRule(channel);
        return rule != null ? "每 " + rule.getIntervalMs() + " 毫秒最多 " + rule.getRate() + " 条" : null;
    }

    /**
     * 被限流的消息隔多久再来。
     *
     * 等待时间指数增长：第 1 次被推迟等 defer-delay-ms，之后每再推迟一次翻一倍，涨到 defer-max-ms 为止。
     * 一条消息反复被推迟，说明这个渠道要很久才轮得到它；每隔一两秒回来抢一次令牌，只是在白费 outbox 表和 MQ 的力气
     *
     * 实际取值在算出来的时间的 1 ~ 2 倍之间随机：让同一批被推迟的消息错开回来，不要每到一秒就一起抢一次令牌
     *
     * @param timesDeferred 这是第几次被推迟，从 1 开始
     */
    public long nextDeferDelayMs(int timesDeferred) {
        // 位移量封顶 30：推迟次数很多时不再翻倍，也避免位移溢出
        int shift = Math.min(Math.max(timesDeferred, 1), 31) - 1;
        long base = Math.min(properties.getDeferDelayMs() << shift,
                Math.max(properties.getDeferMaxMs(), properties.getDeferDelayMs()));
        if (base <= 0) {
            // 配置成了 0 或负数：不等待
            return 0;
        }
        // 随机源的取值范围是 [0, base)，所以结果落在 [base, 2 × base)，不会等于 2 倍
        return base + random.applyAsLong(base);
    }

    /**
     * 只给测试用：把随机源换成确定的
     */
    void setRandom(LongUnaryOperator random) {
        this.random = random;
    }

    private RateLimitProperties.Rule currentRule(Channel channel) {
        return properties.isEnabled() ? properties.getRules().get(channel) : null;
    }

    /**
     * 取令牌。第一次报「配置不存在」，说明 Redis 里的配置丢了（Redis 重启过，或者数据被清空过），
     * 但本地还记着「配置已经写过」。这时把本地的记录清掉、重新写入配置，再取一次
     */
    private boolean acquireOrReapply(RateLimitProperties.Rule rule, Channel channel) {
        for (int attempt = 1; ; attempt++) {
            RRateLimiter limiter = redissonClient.getRateLimiter(KEY_PREFIX + channel.name());
            applyRule(limiter, channel, rule);
            try {
                return limiter.tryAcquire();
            } catch (RedisException ex) {
                boolean configLost = ex.getMessage() != null && ex.getMessage().contains(NOT_INITIALIZED);
                if (attempt > 1 || !configLost) {
                    throw ex;
                }
                appliedRules.remove(channel);
            }
        }
    }

    private void applyRule(RRateLimiter limiter, Channel channel, RateLimitProperties.Rule rule) {
        if (rule.equals(appliedRules.get(channel))) {
            return;
        }
        // RateType.OVERALL：所有实例共用同一份额度，也就是多个应用实例加起来不超过 rate。
        // trySetRate 只在 Redis 里还没有配置时写入（内部是 HSETNX），已经有配置时返回 false、不做任何修改
        boolean created = limiter.trySetRate(RateType.OVERALL, rule.getRate(), Duration.ofMillis(rule.getIntervalMs()));
        if (!created) {
            // Redis 里已经有配置：可能是应用重启之前留下的，也可能是运行时改过。和当前配置不一致时显式覆盖。
            // 配置一致时不动它：setRate 会把这一轮已经用掉的额度清零，相当于多放行一批
            RateLimiterConfig config = limiter.getConfig();
            if (config.getRate().longValue() != rule.getRate()
                    || config.getRateInterval().longValue() != rule.getIntervalMs()) {
                limiter.setRate(RateType.OVERALL, rule.getRate(), Duration.ofMillis(rule.getIntervalMs()));
            }
        }
        appliedRules.put(channel, rule);
    }
}
