package com.reliable.notify.sender.service.dedup;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.List;

/**
 * 频次去重：同一个接收人、同一个模板，任意 T 分钟内最多发 N 次。规则来自模板的 dedup_rule。
 *
 * Redis 里每个「模板 + 接收人」是一个有序集合（ZSET）：成员是发送记录的 ID，分数是这条记录占名额的时间（毫秒）。
 * 窗口内已占的名额数，就是分数落在「最近 T 分钟」里的成员数。
 *
 * 占名额的整个过程是一段 Lua 脚本。Redis 执行脚本时不会穿插别的命令，所以下面四步是原子的：
 *   1. 把分数早于「现在 − T」的成员删掉，它们已经出了窗口
 *   2. 这条记录已经在集合里：不算新的名额，只把时间更新成现在
 *   3. 窗口内的成员数已经到 N：拒绝
 *   4. 否则加入集合
 * 如果拆成几条命令，两个线程可能同时看到「已经有 N − 1 条」然后都放行，结果发出 N + 1 条
 *
 * 这是滑动窗口，不是固定窗口：某一条满了 T 分钟就单独让出名额，不用等整个窗口一起翻页，
 * 所以不会出现「上一分钟发满 N 条、下一分钟又发满 N 条」。集合的过期时间每次都会刷新，
 * 但旧记录不会因此一直留着：决定一条记录还在不在窗口里的是它的分数，不是集合的过期时间
 *
 * 按发送记录 ID 计数，保证的是同一条发送记录不管被重试、被重新投递多少次，都只占一个名额。
 * 如果每次发送前都加一，一条短信重试 3 次就把这个接收人的额度用光了，后面正常的消息会被误判成「发得太频繁」
 *
 * 名额是「先占后还」的：发送前先占住，发送失败再还回去。失败的通知没有打扰到用户，不该占着名额
 *
 * 「现在」取的是应用自己的时钟（测试里可以换成固定的），不是 Redis 服务器的时间，所以多实例部署时依赖各机器的时钟基本同步
 */
@Slf4j
@Component
public class FrequencyDeduper {

    private static final String KEY_PREFIX = "notify:dedup:";

    /**
     * 参数：ARGV[1] 现在的时间（毫秒）、ARGV[2] 窗口长度（毫秒）、ARGV[3] 上限 N、ARGV[4] 发送记录 ID
     *
     * @return 1 表示放行，0 表示超过了上限
     */
    private static final String RESERVE_SCRIPT = """
            local now = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local maxCount = tonumber(ARGV[3])
            local member = ARGV[4]

            -- 1. 出了窗口的记录让出名额
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)

            -- 2. 这条记录已经在窗口里了：上一次发送失败之后的重试，或者发送途中崩溃之后的重新投递。不算新的名额
            if redis.call('ZSCORE', KEYS[1], member) then
                redis.call('ZADD', KEYS[1], now, member)
                redis.call('PEXPIRE', KEYS[1], window)
                return 1
            end

            -- 3. 窗口内的名额已经满了
            if redis.call('ZCARD', KEYS[1]) >= maxCount then
                return 0
            end

            -- 4. 占一个名额
            redis.call('ZADD', KEYS[1], now, member)
            redis.call('PEXPIRE', KEYS[1], window)
            return 1
            """;

    /**
     * 归还名额：把这条发送记录从集合里移除。记录不在集合里时 ZREM 什么都不做，
     * 所以重复归还、或者窗口已经过期之后再归还，都不会出问题
     */
    private static final String RELEASE_SCRIPT = """
            redis.call('ZREM', KEYS[1], ARGV[1])
            return 1
            """;

    @Resource
    private RedissonClient redissonClient;
    @Resource
    private ObjectMapper objectMapper;
    @Resource
    private Clock clock;

    /**
     * 为一次发送占名额
     *
     * @param templateCode 模板编码。Redis 里的 key 由它和接收人组成
     * @param dedupRule    模板的频次规则（JSON），就是模板表里的 dedup_rule 那一列的内容，提交时放进了消息体；为空表示不去重
     * @param recordId     发送记录的 ID。同一条记录不论重试多少次，在这个窗口里都只占一个名额
     * @return 没有被放行时，reason() 里是写给发送记录的原因；被放行且占了名额的，发送失败后要调用 release()
     */
    public DedupTicket reserve(String templateCode, String dedupRule, String receiver, Long recordId) {
        DedupRule rule = parseRule(templateCode, dedupRule);
        if (rule == null) {
            return DedupTicket.pass();
        }
        String key = key(templateCode, receiver);
        String member = String.valueOf(recordId);
        try {
            Long reserved = script().eval(RScript.Mode.READ_WRITE, RESERVE_SCRIPT,
                    RScript.ReturnType.INTEGER, List.of(key),
                    String.valueOf(clock.millis()), String.valueOf(rule.windowMillis()),
                    String.valueOf(rule.maxCount()), member);
            if (reserved != null && reserved == 1L) {
                return DedupTicket.reserved(() -> release(key, member));
            }
            return DedupTicket.block("频次去重：同一接收人在 " + rule.windowMinutes() + " 分钟内最多发 "
                    + rule.maxCount() + " 条，已达到上限");
        } catch (RedisException ex) {
            // Redis 不可用：放行。频次去重是为了少打扰用户，不该因为它自己出故障让通知发不出去
            log.warn("[reserve][Redis 不可用，这次不做频次去重。模板: {}，接收人: {}。原因: {}]",
                    templateCode, receiver, ex.toString());
            return DedupTicket.pass();
        }
    }

    private void release(String key, String member) {
        try {
            script().eval(RScript.Mode.READ_WRITE, RELEASE_SCRIPT,
                    RScript.ReturnType.INTEGER, List.of(key), member);
        } catch (RedisException ex) {
            // 还不回去的后果只是这个名额要等窗口过期才释放，期间这个接收人可能少收一两条，可以接受
            log.warn("[release][归还频次名额失败，这个名额会在窗口过期后自动释放。原因: {}]", ex.toString());
        }
    }

    /**
     * @return 模板的频次规则；没配、或者配得不合法时返回 null（也就是不去重）
     */
    private DedupRule parseRule(String templateCode, String dedupRule) {
        if (dedupRule == null || dedupRule.isBlank()) {
            return null;
        }
        try {
            DedupRule rule = objectMapper.readValue(dedupRule, DedupRule.class);
            if (rule.windowMinutes() <= 0 || rule.maxCount() <= 0) {
                throw new IllegalArgumentException("windowMinutes 和 maxCount 都必须大于 0");
            }
            return rule;
        } catch (Exception ex) {
            // 规则写坏了：宁可多发，也不能因为一条错误的规则把通知全部拦下
            log.warn("[parseRule][模板 {} 的 dedup_rule 不合法，按不去重处理：{}]", templateCode, dedupRule);
            return null;
        }
    }

    /**
     * 执行脚本时必须指定用纯文本编码。
     * Redisson 默认的序列化方式是 Kryo：一个 Java 字符串或数字会被序列化成一段二进制，
     * Lua 脚本里的 tonumber 读不出来，脚本报「attempt to compare nil with number」
     */
    private RScript script() {
        return redissonClient.getScript(StringCodec.INSTANCE);
    }

    private static String key(String templateCode, String receiver) {
        return KEY_PREFIX + templateCode + ":" + receiver;
    }
}
