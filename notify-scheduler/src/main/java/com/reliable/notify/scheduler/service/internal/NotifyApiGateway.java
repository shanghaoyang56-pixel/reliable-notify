package com.reliable.notify.scheduler.service.internal;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.scheduler.client.NotifyApiClient;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.function.Supplier;

/**
 * 定时服务里和接入服务打交道的地方：把 CommonResult 拆开，业务错误转成 ServiceException 交给调用方按业务码处理。
 *
 * 两个方法都受 Sentinel 熔断保护（@SentinelResource，规则见 NotifyApiCircuitBreakerRules）。调用的结果分三种：
 * - ServiceException：接入服务明确回答了业务错误，例如 409（业务键重复）、404（模板不存在）。正常的业务结果，不算失败
 * - UpstreamUnavailableException：连不上、超时，或者答非所问。计入熔断统计
 * - UpstreamCircuitOpenException：熔断器是打开的，这次调用没有发出去
 *
 * 熔断只统计后两种。业务错误用 exceptionsToIgnore 排除了：一轮重新扫描里「已经提醒过」的 409 可能占大多数，
 * 把它们也算进去的话，好好的接入服务会被熔断掉。
 * 没有用 feign.sentinel.enabled=true 那种整合方式，也是因为这个：它把 Feign 调用里抛出来的异常一律计入熔断统计，分不出来
 */
@Slf4j
@Component
public class NotifyApiGateway {

    /**
     * Sentinel 里的资源名，和 NotifyApiCircuitBreakerRules 里的规则对应
     */
    public static final String TEMPLATES_RESOURCE = "remind:notify-api.templates";
    public static final String SEND_RESOURCE = "remind:notify-api.send";

    @Resource
    private NotifyApiClient notifyApiClient;

    /**
     * 提交一条通知
     *
     * @return 请求号
     * @throws ServiceException 接入服务返回了业务错误，例如 409（业务键重复）、404（模板不存在）
     * @throws UpstreamUnavailableException 接入服务连不上或者超时
     * @throws UpstreamCircuitOpenException 熔断器是打开的，没有发起调用
     */
    @SentinelResource(value = SEND_RESOURCE, blockHandler = "sendBlocked", exceptionsToIgnore = ServiceException.class)
    public String send(NotifySendReqVO reqVO) {
        CommonResult<NotifySendRespVO> result = call(() -> notifyApiClient.send(reqVO), "提交通知");
        if (result.getCode() != null && result.getCode() != 0) {
            throw new ServiceException(result.getCode(), result.getMsg());
        }
        if (result.getData() == null || result.getData().getRequestId() == null) {
            throw new UpstreamUnavailableException("提交通知",
                    new IllegalStateException("接入服务受理了请求，但没有返回请求号"));
        }
        return result.getData().getRequestId();
    }

    /**
     * 熔断器打开时 send 的去向：不发请求，直接告诉调用方「这一轮提前结束」
     */
    public String sendBlocked(NotifySendReqVO reqVO, BlockException ex) {
        log.warn("[sendBlocked][接入服务的熔断器是打开的，这次没有发起调用，这条提醒留到下一轮]");
        throw new UpstreamCircuitOpenException(SEND_RESOURCE, "提交通知", ex);
    }

    /**
     * 按配置里的顺序取回这些模板的渠道。配置了但不存在的模板不在返回结果里
     *
     * @throws UpstreamUnavailableException 接入服务连不上、超时，或者没有返回模板
     * @throws UpstreamCircuitOpenException 熔断器是打开的，没有发起调用
     */
    @SentinelResource(value = TEMPLATES_RESOURCE, blockHandler = "templatesBlocked",
            exceptionsToIgnore = ServiceException.class)
    public List<TemplateInfo> templates(List<String> codes) {
        CommonResult<List<TemplateInfo>> result = call(() -> notifyApiClient.templates(codes), "取模板");
        if (result.getCode() != null && result.getCode() != 0) {
            throw new UpstreamUnavailableException("取模板",
                    new IllegalStateException("接入服务返回了错误：" + result.getMsg()));
        }
        if (result.getData() == null) {
            throw new UpstreamUnavailableException("取模板", new IllegalStateException("接入服务没有返回模板"));
        }
        return result.getData();
    }

    /**
     * 熔断器打开时 templates 的去向：不发请求，直接告诉调用方这一轮扫描做不了
     */
    public List<TemplateInfo> templatesBlocked(List<String> codes, BlockException ex) {
        log.warn("[templatesBlocked][接入服务的熔断器是打开的，这一轮提醒扫描不做了，留到下一轮]");
        throw new UpstreamCircuitOpenException(TEMPLATES_RESOURCE, "取模板", ex);
    }

    /**
     * 发起一次调用。业务错误（ErrorDecoder 翻译出来的 ServiceException）原样抛出；
     * 其余的运行时异常，连不上、超时、返回的东西不是 CommonResult，都算接入服务不可用
     */
    private static <T> CommonResult<T> call(Supplier<CommonResult<T>> invocation, String action) {
        CommonResult<T> result;
        try {
            result = invocation.get();
        } catch (ServiceException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            throw new UpstreamUnavailableException(action, ex);
        }
        if (result == null) {
            throw new UpstreamUnavailableException(action, new IllegalStateException("接入服务没有返回任何内容"));
        }
        return result;
    }
}
