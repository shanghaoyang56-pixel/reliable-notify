package com.reliable.notify.sender.channel;


import com.reliable.notify.common.Channel;

/**
 * 渠道处理器。每接入一个渠道（邮件、短信、站内信…）就加一个实现，消费者不关心渠道的具体差异
 */
public interface ChannelHandler {

    /**
     * @return 这个处理器负责的渠道
     */
    Channel channel();

    /**
     * 把消息发出去。
     *
     * 发送失败时抛异常：能自己判断「重试有没有意义」的，抛 ChannelSendException 并带上标记；
     * 判断不了的（例如邮件服务器抛出来的原始异常）原样往上抛，由 ChannelErrorClassifier 统一分类
     *
     * @param message 待发消息
     */
    void send(SendMessage message);
}
