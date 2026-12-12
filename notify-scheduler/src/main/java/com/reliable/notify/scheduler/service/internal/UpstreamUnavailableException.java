package com.reliable.notify.scheduler.service.internal;

/**
 * 接入服务连不上、超时，或者没有给出正常的回答。
 *
 * 和 ServiceException 分开：ServiceException 是接入服务明确回答了业务错误（409 业务键重复、404 模板不存在），属于正常结果；
 * 这个是调用本身失败了。熔断只看后者，见 NotifyApiGateway 上的说明
 */
public class UpstreamUnavailableException extends RuntimeException {

    public UpstreamUnavailableException(String action, Throwable cause) {
        super("接入服务暂时不可用，没法" + action + "。" + (cause != null ? "原因：" + cause : ""), cause);
    }
}
