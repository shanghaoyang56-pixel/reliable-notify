package com.reliable.notify.sender.client;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.RpcClientConfiguration;
import com.reliable.notify.common.rpc.TemplateDetail;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * 调用接入服务。
 *
 * 通知请求、模板、接入服务的 outbox 都归接入服务，发送服务的数据库账号读不到它们。
 * 发送服务只在少数几种情况下需要它们：手里的消息体不完整时要补全，人工补偿和超时重发时要重新拿到原始消息体，
 * 同步对照接口要渲染模板。发送本身不需要：消息里已经带了全部数据
 *
 * name 是对方在 Nacos 上注册的服务名（它的 spring.application.name）。不写 url：每次调用先到 Nacos 查这个服务当前的实例，挑一个连过去
 */
@FeignClient(name = "notify-api", configuration = RpcClientConfiguration.class)
public interface NotifyApiClient {

    /**
     * 一个请求最初提交时的消息体（带发送所需的全部数据）
     */
    @GetMapping("/internal/notify/requests/{requestId}/payload")
    CommonResult<OutboxPayload> payload(@PathVariable("requestId") String requestId);

    /**
     * 一份模板的完整内容
     */
    @GetMapping("/internal/notify/templates/{code}")
    CommonResult<TemplateDetail> template(@PathVariable("code") String code);
}
