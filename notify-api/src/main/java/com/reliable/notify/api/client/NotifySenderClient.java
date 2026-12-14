package com.reliable.notify.api.client;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.RpcClientConfiguration;
import com.reliable.notify.common.rpc.SendTrace;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

/**
 * 调用发送服务。
 *
 * 发送记录、状态变更日志、发送服务自己的本地消息表都归发送服务，这个服务的账号读不到它们，
 * 要展示给业务方看（链路查询）只能找它要
 *
 * name 是对方在 Nacos 上注册的服务名（它的 spring.application.name）。不写 url：每次调用先到 Nacos 查这个服务当前的实例，挑一个连过去。
 * 发送服务起几个实例、在哪个端口，这里都不用知道
 */
@FeignClient(name = "notify-sender", configuration = RpcClientConfiguration.class)
public interface NotifySenderClient {
    @GetMapping("/internal/backlog/ready")
    CommonResult<Long> readyBacklog();

    /**
     * 一个请求在发送服务那边的链路数据
     *
     * @throws com.reliable.notify.common.ServiceException 请求不存在
     */
    @GetMapping("/internal/notify/requests/{requestId}/trace")
    CommonResult<SendTrace> sendTrace(@PathVariable("requestId") String requestId);

    /**
     * 让发送服务清理它自己的过期数据（状态变更日志、已投递的 send_outbox 消息）。
     * 收到就返回，删除在发送服务自己的线程里做
     */
    @PostMapping("/internal/retention/cleanup")
    CommonResult<Boolean> triggerCleanup(@RequestBody RetentionCleanupRequest request);
}
