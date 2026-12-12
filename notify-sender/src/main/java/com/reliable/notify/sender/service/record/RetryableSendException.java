package com.reliable.notify.sender.service.record;

/**
 * 有接收人发送失败、而且值得重试。抛出去之后 RocketMQ 会按延迟级别重新投递这条消息
 */
public class RetryableSendException extends RuntimeException {

    public RetryableSendException(String message) {
        super(message);
    }
}
