package com.reliable.notify.channel;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * mock 短信渠道失败时模拟哪种错误，用来分别验证「重试后成功」和「不重试直接标 FAILED」两条路径
 */
@Getter
@AllArgsConstructor
public enum MockSmsFailKind {

    /**
     * 模拟供应商系统繁忙，类似真实短信商的 isp.SYSTEM_ERROR
     */
    RETRYABLE(true, "isp.SYSTEM_ERROR（系统繁忙）"),

    /**
     * 模拟号码异常，类似真实短信商的 isv.MOBILE_NUMBER_ILLEGAL
     */
    NON_RETRYABLE(false, "isv.MOBILE_NUMBER_ILLEGAL（号码异常）");

    /**
     * 这种错误重试有没有意义
     */
    private final boolean retryable;

    /**
     * 模拟的供应商错误码
     */
    private final String code;
}
