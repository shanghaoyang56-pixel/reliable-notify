package com.reliable.notify.sender.channel;


import com.reliable.notify.common.MockSmsFailKind;

/**
 * mock 短信供应商返回的错误。错误码仿照主流短信商的命名
 */
public class MockSmsProviderException extends ChannelSendException {

    public MockSmsProviderException(MockSmsFailKind failKind, String phone) {
        super(failKind.isRetryable(), "短信供应商返回错误 " + failKind.getCode() + "，手机号：" + phone);
    }
}
