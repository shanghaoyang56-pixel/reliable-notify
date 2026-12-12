package com.reliable.notify.common;

import lombok.Getter;

/**
 * 业务异常：由 GlobalExceptionHandler 转成 CommonResult 返回给调用方，不会打印 error 日志
 */
@Getter
public class ServiceException extends RuntimeException {

    private final int code;

    public ServiceException(ErrorCode errorCode) {
        super(errorCode.getMsg());
        this.code = errorCode.getCode();
    }

    public ServiceException(ErrorCode errorCode, String message) {
        super(message);
        this.code = errorCode.getCode();
    }

    /**
     * 按业务码构造。用在「别的服务用 CommonResult 回答了一个业务错误，这里原样转述」的场合
     */
    public ServiceException(int code, String message) {
        super(message);
        this.code = code;
    }
}
