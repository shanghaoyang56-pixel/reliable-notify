package com.reliable.notify.channel;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Random;
import java.util.regex.Pattern;

/**
 * mock 短信渠道：不接真实短信商，用一个会随机失败的处理器代替。
 * 延迟和失败率都可以在运行时通过 PUT /admin/mock-sms/config 调整，专门用来测重试和死信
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

    private final Random random = new Random();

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
        log.info("[send][短信已发送，recordId: {}，手机号: {}]", message.recordId(), phone);
    }
}
