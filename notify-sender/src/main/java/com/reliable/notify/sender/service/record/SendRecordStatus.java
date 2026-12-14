package com.reliable.notify.sender.service.record;

/**
 * 发送记录的状态。
 *
 * 正常路径：PENDING → SENDING → SUCCESS
 * 可重试的失败：SENDING → PENDING，等 RocketMQ 重新投递后再走一遍
 * 不可重试的失败：SENDING → FAILED，到此为止
 * 重试耗尽：PENDING → DEAD（由死信消费者处理），等人工补偿：DEAD → PENDING
 * 被规则拦下（频次去重）：SENDING → FILTERED
 * 这一次不发、稍后再发（渠道限流、夜间屏蔽）：SENDING → PENDING，同时写一条延迟的 outbox 消息把它重新带回来
 */
public enum SendRecordStatus {

    /**
     * 待发送。记录刚创建，或者上一次是可重试的失败
     */
    PENDING,

    /**
     * 发送中。有线程正在调用渠道
     */
    SENDING,

    /**
     * 已发送成功
     */
    SUCCESS,

    /**
     * 不可重试的失败，例如收件人地址不合法
     */
    FAILED,

    /**
     * 重试次数耗尽，消息进了死信队列，等人工补偿
     */
    DEAD,

    /**
     * 被规则拦下，没有发送，例如同一接收人发送太频繁
     */
    FILTERED,

    /** 渠道结果不确定，暂停自动重发，等待核查。 */
    UNKNOWN
}
