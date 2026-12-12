package com.reliable.notify.scheduler.service.internal;

/**
 * 接入服务的熔断器是打开的，这次调用没有发出去就失败了。
 *
 * 是「快速失败」，不是故障：熔断器打开说明刚才连续几次调用接入服务都失败，再调也多半是白等。
 * 提醒这一轮不提交了，留到下一轮扫描再生成，所以调用方把它当成「这一轮提前结束」处理，不算发送失败
 */
public class UpstreamCircuitOpenException extends RuntimeException {

    public UpstreamCircuitOpenException(String resource, String action, Throwable cause) {
        super("接入服务的熔断器已打开，这次没有向它发起调用：" + action + "（Sentinel 资源 " + resource + "）", cause);
    }
}
