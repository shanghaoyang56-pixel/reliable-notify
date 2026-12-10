package com.reliable.notify.service.dedup;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.dal.dataobject.NotifyTemplateDO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 频次去重：同一个接收人、同一个模板，在一段时间窗口内最多发 N 次。规则来自模板的 dedup_rule。
 *
 * Redis 里每个「模板 + 接收人」是一个集合，过期时间挂在集合上。集合的成员是窗口内已经占掉名额的发送记录 ID，
 * 名额数就是集合的大小。按发送记录 ID 计数，保证的是：同一条发送记录不管被重试、被重新投递多少次，都只占一个名额。
 * 如果只做一个计数器、每次发送前都加一，一条短信重试 3 次就把这个接收人的额度用光了，后面正常的消息会被误判成「发得太频繁」
 *
 * 名额是「先占后还」的：发送前先占住，发送失败再还回去。失败的通知没有打扰到用户，不该占着名额
 *
 * 窗口是从第一条开始算的固定窗口，不是滑动窗口，所以窗口交界处可能比上限多发了接近一倍。对「别给用户发太多」
 * 这个目的来说够用；滑动窗口要记录每次发送的时间戳，成本高得多
 */
@Slf4j
@Component
public class FrequencyDeduper {

    private static final String KEY_PREFIX = "notify:dedup:";

    /**
     * 把一条发送记录加进集合，并判断名额够不够。两步必须在 Redis 里原子完成：
     * 拆成「先数集合大小、再比较、再加」的话，两个线程同时给同一个接收人发消息，会都看到「还没到上限」然后都放行
     */
    private static final String RESERVE_SCRIPT = """
            local added = redis.call('SADD', KEYS[1], ARGV[1])
            if added == 0 then
                -- 这条记录在这个窗口里已经占过名额了（上一次发送失败之后的重试）：不再占新的，直接放行
                return 1
            end
            local size = redis.call('SCARD', KEYS[1])
            if size > tonumber(ARGV[2]) then
                -- 超过上限：把刚加进去的这一条移除，集合里仍然是「已经占掉的名额」
                redis.call('SREM', KEYS[1], ARGV[1])
                return 0
            end
            if size == 1 then
                -- 这个窗口的第一条：设过期时间。和上面的 SADD 在同一段脚本里，不会出现「加了名额却没设过期时间」的集合
                redis.call('PEXPIRE', KEYS[1], ARGV[3])
            end
            return 1
            """;

    /**
     * 归还名额：把这条发送记录从集合里移除。记录不在集合里时 SREM 什么都不做，
     * 所以重复归还、或者窗口已经过期之后再归还，都不会出问题
     */
    private static final String RELEASE_SCRIPT = """
            redis.call('SREM', KEYS[1], ARGV[1])
            return 1
            """;

    @Resource
    private RedissonClient redissonClient;
    @Resource
    private ObjectMapper objectMapper;

    /**
     * 为一次发送占名额
     *
     * @param recordId 发送记录的 ID。同一条记录不论重试多少次，在这个窗口里都只占一个名额
     * @return 没有被放行时，reason() 里是写给发送记录的原因；被放行且占了名额的，发送失败后要调用 release()
     */
    public DedupTicket reserve(NotifyTemplateDO template, String receiver, Long recordId) {
        DedupRule rule = parseRule(template);
        if (rule == null) {
            return DedupTicket.pass();
        }
        String key = key(template.getCode(), receiver);
        String member = String.valueOf(recordId);
        try {
            Long reserved = script().eval(RScript.Mode.READ_WRITE, RESERVE_SCRIPT,
                    RScript.ReturnType.INTEGER, List.of(key),
                    member, String.valueOf(rule.maxCount()), String.valueOf(rule.windowMillis()));
            if (reserved != null && reserved == 1L) {
                return DedupTicket.reserved(() -> release(key, member));
            }
            return DedupTicket.block("频次去重：同一接收人在 " + rule.windowMinutes() + " 分钟内最多发 "
                    + rule.maxCount() + " 条，已达到上限");
        } catch (RedisException ex) {
            // Redis 不可用：放行。频次去重是为了少打扰用户，不该因为它自己出故障让通知发不出去
            log.warn("[reserve][Redis 不可用，这次不做频次去重。模板: {}，接收人: {}。原因: {}]",
                    template.getCode(), receiver, ex.toString());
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
    private DedupRule parseRule(NotifyTemplateDO template) {
        if (template == null || template.getDedupRule() == null || template.getDedupRule().isBlank()) {
            return null;
        }
        try {
            DedupRule rule = objectMapper.readValue(template.getDedupRule(), DedupRule.class);
            if (rule.windowMinutes() <= 0 || rule.maxCount() <= 0) {
                throw new IllegalArgumentException("windowMinutes 和 maxCount 都必须大于 0");
            }
            return rule;
        } catch (Exception ex) {
            // 规则写坏了：宁可多发，也不要因为一条错误的规则把通知全部拦下
            log.warn("[parseRule][模板 {} 的 dedup_rule 不合法，按不去重处理：{}]", template.getCode(), template.getDedupRule());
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
