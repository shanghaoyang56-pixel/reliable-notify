package com.reliable.notify.sender.channel;

import lombok.Getter;

/**
 * 渠道发送异常，自带「重试有没有意义」的判断。
 *
 * 可重试：超时、限流、服务端临时故障，重试可能成功。
 * 不可重试：收件人地址不合法、模板变量缺失，重试多少次结果都一样，不该浪费重试次数
 */
@Getter
public class ChannelSendException extends RuntimeException {

    /**
     * 这个错误重试有没有意义
     */
    private final boolean retryable;

    public ChannelSendException(boolean retryable, String message) {
        super(message);
        this.retryable = retryable;
    }

    public ChannelSendException(boolean retryable, String message, Throwable cause) {
        super(message, cause);
        this.retryable = retryable;
    }
}
