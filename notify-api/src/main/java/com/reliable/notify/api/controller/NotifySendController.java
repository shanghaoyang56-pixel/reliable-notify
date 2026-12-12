package com.reliable.notify.api.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.api.service.notify.NotifyService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;
import com.reliable.notify.api.controller.NotifySendController;

@Tag(name = "通知发送")
@RestController
@RequestMapping("/notify")
@Validated
public class NotifySendController {

    @Resource
    private NotifyService notifyService;

    @PostMapping("/send")
    @Operation(summary = "提交一条通知",
            description = "只做一件事：把请求和待投递消息写进同一个本地事务，然后立即返回 requestId。发送在后台异步进行")
    public CommonResult<NotifySendRespVO> send(@Valid @RequestBody NotifySendReqVO reqVO) {
        return success(new NotifySendRespVO(notifyService.send(reqVO)));
    }
}
