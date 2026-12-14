package com.reliable.notify.sender.channel;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import com.reliable.notify.common.Channel;

/**
 * mock 短信渠道：不接真实短信商，用一个会随机失败的处理器代替。
 * 延迟和失败率都可以在运行时调整（在 Nacos 配置中心里改 notify.channel.mock-sms，不用重启），专门用来测重试和死信
 */
@Component
@Slf4j
public class MockSmsChannelHandler implements ChannelHandler {

    /**
     * 11 位手机号，以 1 开头
     */
    private static final Pattern PHONE = Pattern.compile("^1\\d{10}$");

    @Resource
    private MockSmsProperties properties;
    @Resource
    private SmsReceipts receipts;

    private final Random random = new Random();

    /**
     * 每个接收人实际发送成功的次数。只在内存里，重启就没了。
     * 测试和压测用它来对账「没有一条记录被发送超过一次」，查询方式见 AdminMockSmsController
     */
    private final Map<String, AtomicInteger> sentCountByReceiver = new ConcurrentHashMap<>();

    @Override
    public Channel channel() {
        return Channel.SMS;
    }

    @Override
    public void send(SendMessage message) {
        // 1. 校验手机号。号码本身不合法的话，重试多少次都没用
        String phone = message.receiver();
        if (!PHONE.matcher(phone).matches()) {
            throw new InvalidReceiverException("手机号不合法：" + phone);
        }

        // 同步压测没有发送记录，保留每次独立调用的语义。
        if (message.recordId() != null && receipts.accepted(message.requestId(), message.recordId())) return;

        // 2. 模拟供应商的处理耗时
        long delayMs = properties.getDelayMs();
        if (delayMs > 0) {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new ChannelSendException(true, "发送被中断", ex);
            }
        }

        // 3. 按失败率随机失败
        if (random.nextDouble() < properties.getFailRate()) {
            throw new MockSmsProviderException(properties.getFailKind(), phone);
        }
        // 并发请求只有首次受理才计数，持久回执是对账依据。
        if (message.recordId() != null && !receipts.accept(message.requestId(), message.recordId())) return;
        sentCountByReceiver.computeIfAbsent(phone, key -> new AtomicInteger()).incrementAndGet();
        log.info("[send][短信已发送，recordId: {}，手机号: {}]", message.recordId(), phone);
    }

    /**
     * @return 这个接收人实际收到几条短信
     */
    public int sentCount(String receiver) {
        AtomicInteger count = sentCountByReceiver.get(receiver);
        return count != null ? count.get() : 0;
    }

    /**
     * @return 每个接收人各收到了几条，按手机号排序
     */
    public Map<String, Integer> sentCounts() {
        Map<String, Integer> snapshot = new TreeMap<>();
        sentCountByReceiver.forEach((receiver, count) -> snapshot.put(receiver, count.get()));
        return snapshot;
    }

    /**
     * 清空计数。压测和测试每组开始之前调用
     */
    public void resetSentCounts() {
        sentCountByReceiver.clear();
    }
}
