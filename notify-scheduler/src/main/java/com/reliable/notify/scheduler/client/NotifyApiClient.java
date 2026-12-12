package com.reliable.notify.scheduler.client;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.RpcClientConfiguration;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;

/**
 * 调用接入服务。
 *
 * 通知请求、本地消息表、模板都归接入服务，定时服务的数据库账号只有 patent_fee 的权限，
 * 所以生成提醒不是自己往通知相关的表里写，而是调用接入服务的发送接口，和业务方手工提交走的是同一个入口
 *
 * name 是对方在 Nacos 上注册的服务名（它的 spring.application.name）。不写 url：每次调用先到 Nacos 查这个服务当前的实例，挑一个连过去
 */
@FeignClient(name = "notify-api", configuration = RpcClientConfiguration.class)
public interface NotifyApiClient {

    /**
     * 提交一条通知，和业务方调的是同一个接口。
     * 业务键重复时接入服务返回 409，会被翻译成 ServiceException
     *
     * @return data 和业务方拿到的完全一样，里面是请求号
     */
    @PostMapping("/notify/send")
    CommonResult<NotifySendRespVO> send(@RequestBody NotifySendReqVO reqVO);

    /**
     * 按编码批量取模板的渠道，用来决定提醒发给谁
     */
    @GetMapping("/internal/notify/templates")
    CommonResult<List<TemplateInfo>> templates(@RequestParam("codes") List<String> codes);

    /**
     * 让接入服务清理它自己的过期数据（已投递的 outbox 消息）
     */
    @PostMapping("/internal/retention/cleanup")
    CommonResult<Boolean> triggerCleanup(@RequestBody RetentionCleanupRequest request);
}
