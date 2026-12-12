package com.reliable.notify.sender.service.internal;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.sender.client.NotifyApiClient;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * 发送服务里唯一一处向接入服务要数据的地方。
 *
 * 调用失败时分两种：接入服务明确回答「没有这个东西」（404，原样抛出去），和接入服务根本连不上、或者超时了
 * （网络异常，翻译成 503：调用方知道这是暂时的，稍后重试就行）
 */
@Slf4j
@Component
public class NotifyApiGateway {

    @Resource
    private NotifyApiClient notifyApiClient;

    /**
     * 一个请求最初提交时的消息体
     *
     * @throws com.reliable.notify.common.ServiceException 请求不存在（404），或者接入服务不可用（503）
     */
    public OutboxPayload payloadOf(String requestId) {
        CommonResult<OutboxPayload> result = notifyApiClient.payload(requestId);
        OutboxPayload payload = unwrap(result, "消息体");
        if (payload == null || !payload.isComplete()) {
            throw new IllegalStateException("接入服务返回的消息体不完整。requestId: " + requestId);
        }
        return payload;
    }

    /**
     * 一份模板的完整内容
     *
     * @throws com.reliable.notify.common.ServiceException 模板不存在（404），或者接入服务不可用（503）
     */
    public TemplateDetail templateOf(String templateCode) {
        return unwrap(notifyApiClient.template(templateCode), "模板");
    }

    private static <T> T unwrap(CommonResult<T> result, String what) {
        if (result == null) {
            throw new IllegalStateException("接入服务没有返回" + what);
        }
        if (result.getCode() != null && result.getCode() != 0) {
            throw new ServiceException(result.getCode(), result.getMsg());
        }
        return result.getData();
    }

    /**
     * 把「接入服务连不上 / 超时」这类调用异常翻译成 503。
     * 接入服务自己返回的业务错误（404、409 等）已经被 Feign 的错误翻译器转成 ServiceException，原样抛出
     */
    public static ServiceException unavailable(String action, RuntimeException ex) {
        log.warn("[unavailable][向接入服务{}时对方不可用，稍后重试。原因: {}]", action, ex.toString());
        return new ServiceException(ErrorCode.UPSTREAM_UNAVAILABLE, "接入服务暂时不可用，没法" + action + "，请稍后重试");
    }
}
