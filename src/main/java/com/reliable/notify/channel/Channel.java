package com.reliable.notify.channel;

/**
 * 发送渠道。一个模板只对应一个渠道
 */
public enum Channel {

    /**
     * 邮件，发到本地 Mailpit
     */
    EMAIL,

    /**
     * 短信，不接真实短信商，用 mock 渠道代替
     */
    SMS
}
