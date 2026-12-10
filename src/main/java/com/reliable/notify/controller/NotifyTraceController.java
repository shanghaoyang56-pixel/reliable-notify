package com.reliable.notify.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.controller.vo.NotifyTraceRespVO;
import com.reliable.notify.service.trace.NotifyTraceService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;

@Tag(name = "通知链路")
@RestController
@RequestMapping("/notify")
public class NotifyTraceController {

    @Resource
    private NotifyTraceService notifyTraceService;

    @GetMapping("/{requestId}/trace")
    @Operation(summary = "查询一条通知的全链路",
            description = "返回请求本身、对应的 outbox 消息、每个接收人的发送记录，以及每条记录完整的状态变更历史")
    public CommonResult<NotifyTraceRespVO> getTrace(@PathVariable("requestId") String requestId) {
        return success(notifyTraceService.getTrace(requestId));
    }
}
