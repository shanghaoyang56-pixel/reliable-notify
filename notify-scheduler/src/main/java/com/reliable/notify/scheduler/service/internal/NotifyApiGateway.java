package com.reliable.notify.scheduler.service.internal;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.scheduler.client.NotifyApiClient;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 定时服务里和接入服务打交道的地方：把 CommonResult 拆开，业务错误转成 ServiceException 交给调用方按业务码处理
 */
@Component
public class NotifyApiGateway {

    @Resource
    private NotifyApiClient notifyApiClient;

    /**
     * 提交一条通知
     *
     * @return 请求号
     * @throws ServiceException 接入服务返回了业务错误，例如 409（业务键重复）、404（模板不存在）
     * @throws RuntimeException 接入服务连不上或者超时
     */
    public String send(NotifySendReqVO reqVO) {
        CommonResult<NotifySendRespVO> result = notifyApiClient.send(reqVO);
        if (result == null) {
            throw new IllegalStateException("接入服务没有返回任何内容");
        }
        if (result.getCode() != null && result.getCode() != 0) {
            throw new ServiceException(result.getCode(), result.getMsg());
        }
        if (result.getData() == null || result.getData().getRequestId() == null) {
            throw new IllegalStateException("接入服务受理了请求，但没有返回请求号");
        }
        return result.getData().getRequestId();
    }

    /**
     * 按配置里的顺序取回这些模板的渠道。配置了但不存在的模板不在返回结果里
     *
     * @throws RuntimeException 接入服务连不上或者超时
     */
    public List<TemplateInfo> templates(List<String> codes) {
        CommonResult<List<TemplateInfo>> result = notifyApiClient.templates(codes);
        if (result == null || result.getData() == null) {
            throw new IllegalStateException("接入服务没有返回模板");
        }
        return result.getData();
    }
}
