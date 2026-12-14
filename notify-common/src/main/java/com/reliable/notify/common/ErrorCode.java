package com.reliable.notify.common;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * 业务错误码。code 直接当 HTTP 状态码用，所以接口返回 4xx 时 body 里的 code 和 HTTP 状态码是同一个数
 */
@Getter
@AllArgsConstructor
public enum ErrorCode {

    BAD_REQUEST(400, "请求参数不正确"),
    OVERLOADED(429, "通知积压，暂未受理，请稍后重试"),
    NOT_FOUND(404, "资源不存在"),
    BIZ_KEY_DUPLICATE(409, "重复的通知请求"),
    PATENT_NO_DUPLICATE(409, "专利号已存在"),
    STATE_CONFLICT(409, "记录的当前状态不允许这个操作"),
    // 服务之间调用时对方不可用。业务码直接当 HTTP 状态码用，所以它是 503
    UPSTREAM_UNAVAILABLE(503, "依赖的服务暂时不可用，请稍后重试"),
    INTERNAL_ERROR(500, "系统内部异常");

    private final int code;
    private final String msg;
}
