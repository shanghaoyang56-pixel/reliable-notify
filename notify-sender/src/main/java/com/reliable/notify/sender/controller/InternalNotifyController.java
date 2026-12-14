package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.SendTrace;
import com.reliable.notify.sender.service.internal.SendTraceService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 内部接口：给别的服务（接入服务、定时服务）用的，不是给业务方的。
 *
 * 服务之间不直接读对方的表（数据库账号没有权限），要对方的数据就调这里的接口。
 * 这些路径不在网关的路由规则里，从外面访问不到
 */
@Tag(name = "内部接口：服务之间调用")
@RestController
@RequestMapping("/internal")
public class InternalNotifyController {
    @Resource
    private com.reliable.notify.sender.service.record.SenderMetrics senderMetrics;

    @GetMapping("/backlog/ready")
    public CommonResult<Long> readyBacklog() {
        return success(senderMetrics.readyBacklog());
    }

    @Resource
    private SendTraceService sendTraceService;

    /**
     * 发送服务的清理执行者，见 SendCleanupConfig
     */
    @Resource(name = "sendRetentionCleanupWorker")
    private RetentionCleanupWorker retentionCleanupWorker;

    @GetMapping("/notify/requests/{requestId}/trace")
    @Operation(summary = "取一个请求在发送服务这边的链路数据",
            description = "每个接收人的发送记录和状态变更历史，以及发送服务自己写的延迟投递消息。接入服务的链路查询接口用它来拼出全链路")
    public CommonResult<SendTrace> trace(@PathVariable("requestId") String requestId) {
        return success(sendTraceService.traceOf(requestId));
    }

    @PostMapping("/retention/cleanup")
    @Operation(summary = "触发一次过期数据清理（删过期的状态变更日志和已投递的 send_outbox 消息）",
            description = "定时服务到点后调用。收到就返回，删除在本服务自己的线程里做，不会占着这里的请求线程")
    public CommonResult<Boolean> triggerCleanup(@RequestBody RetentionCleanupRequest request) {
        // 返回 true 表示接下了这一轮；false 表示上一轮还没跑完，这次没有重复触发
        return success(retentionCleanupWorker.trigger(request));
    }
}
