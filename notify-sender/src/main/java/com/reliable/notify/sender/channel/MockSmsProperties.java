package com.reliable.notify.sender.channel;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import com.reliable.notify.common.MockSmsFailKind;

/**
 * mock 短信渠道的配置。启动时从 application.yml 读入，运行时可以通过 PUT /admin/mock-sms/config 修改
 */
@Component
@ConfigurationProperties(prefix = "notify.channel.mock-sms")
public class MockSmsProperties {

    /**
     * 模拟供应商的处理耗时，单位毫秒
     */
    private volatile long delayMs = 50;

    /**
     * 失败率，0.0 ~ 1.0
     */
    private volatile double failRate = 0.0;

    /**
     * 失败时模拟哪种错误
     */
    private volatile MockSmsFailKind failKind = MockSmsFailKind.RETRYABLE;

    public long getDelayMs() {
        return delayMs;
    }

    public void setDelayMs(long delayMs) {
        this.delayMs = delayMs;
    }

    public double getFailRate() {
        return failRate;
    }

    public void setFailRate(double failRate) {
        this.failRate = failRate;
    }

    public MockSmsFailKind getFailKind() {
        return failKind;
    }

    public void setFailKind(MockSmsFailKind failKind) {
        this.failKind = failKind;
    }
}
