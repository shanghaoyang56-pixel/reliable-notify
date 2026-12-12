package com.reliable.notify.sender.channel;

/**
 * 收件人地址不合法。重试没有意义，所以是不可重试错误
 */
public class InvalidReceiverException extends ChannelSendException {

    public InvalidReceiverException(String message) {
        super(false, message);
    }

    public InvalidReceiverException(String message, Throwable cause) {
        super(false, message, cause);
    }
}
