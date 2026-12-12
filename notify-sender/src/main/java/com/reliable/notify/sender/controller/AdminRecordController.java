package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.SendRecordRespVO;
import com.reliable.notify.sender.service.record.SendRecordService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;

@Tag(name = "管理：发送记录")
@RestController
@RequestMapping("/admin/records")
public class AdminRecordController {

    @Resource
    private SendRecordService sendRecordService;

    @PostMapping("/{id}/retry")
    @Operation(summary = "人工补偿一条 DEAD 记录",
            description = "把 DEAD 的发送记录重置为 PENDING，并往发送服务自己的本地消息表写一条重新投递的消息，"
                    + "走和正常消息一样的投递链路再发一次。这条通知的内容要向接入服务取，接入服务不可用时返回 503。"
                    + "记录的 ID 从 GET /notify/{requestId}/trace 里拿")
    public CommonResult<SendRecordRespVO> retry(@PathVariable("id") Long id) {
        return success(SendRecordResponses.from(sendRecordService.retryDeadRecord(id)));
    }
}
