package com.reliable.notify.api.controller;

import com.reliable.notify.api.service.internal.InternalNotifyService;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import com.reliable.notify.common.rpc.TemplateInfo;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 内部接口：给别的服务（发送服务、定时服务）用的，不是给业务方的。
 *
 * 服务之间不直接读对方的表（数据库账号没有权限），要对方的数据就调这里的接口。
 * 这些路径不在网关的路由规则里，从外面访问不到
 */
@Tag(name = "内部接口：服务之间调用")
@RestController
@RequestMapping("/internal")
public class InternalNotifyController {

    @Resource
    private InternalNotifyService internalNotifyService;
    /**
     * 接入服务的清理执行者，见 OutboxCleanupConfig
     */
    @Resource(name = "outboxRetentionCleanupWorker")
    private RetentionCleanupWorker retentionCleanupWorker;

    @GetMapping("/notify/requests/{requestId}/payload")
    @Operation(summary = "取一个请求最初提交时的消息体",
            description = "发送服务手里的消息体不完整时（拆分之前提交的旧格式消息）用它来补全")
    public CommonResult<OutboxPayload> payload(@PathVariable("requestId") String requestId) {
        return success(internalNotifyService.payloadOf(requestId));
    }

    @GetMapping("/notify/templates")
    @Operation(summary = "按编码批量取模板的渠道",
            description = "定时服务生成提醒时用它决定收件人取负责人的邮箱还是手机号。配置了但不存在的模板不返回")
    public CommonResult<List<TemplateInfo>> templates(@RequestParam("codes") List<String> codes) {
        return success(internalNotifyService.templateInfos(codes));
    }

    @GetMapping("/notify/templates/{code}")
    @Operation(summary = "取一份模板的完整内容")
    public CommonResult<TemplateDetail> template(@PathVariable("code") String code) {
        return success(internalNotifyService.templateOf(code));
    }

    @PostMapping("/retention/cleanup")
    @Operation(summary = "触发一次过期数据清理（删过期的 outbox 消息）",
            description = "定时服务到点后调用。收到就返回，删除在本服务自己的线程里做，不会占着这里的请求线程")
    public CommonResult<Boolean> triggerCleanup(@RequestBody RetentionCleanupRequest request) {
        // 返回 true 表示接下了这一轮；false 表示上一轮还没跑完，这次没有重复触发
        return success(retentionCleanupWorker.trigger(request));
    }
}
