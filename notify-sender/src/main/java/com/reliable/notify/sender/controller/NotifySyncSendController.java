package com.reliable.notify.sender.controller;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.sender.service.sync.SyncSendService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.annotation.Resource;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import static com.reliable.notify.common.CommonResult.success;

/**
 * 同步对照接口。只在压测时打开（notify.compare.sync-endpoint-enabled=true）：
 * 同样的请求在请求线程里直接调渠道，和 POST /notify/send 比接口延迟
 */
@Tag(name = "对照：同步发送（仅压测）")
@RestController
@RequestMapping("/notify")
@ConditionalOnProperty(name = "notify.compare.sync-endpoint-enabled", havingValue = "true")
public class NotifySyncSendController {

    @Resource
    private SyncSendService syncSendService;

    @PostMapping("/send-sync")
    @Operation(summary = "同步发送（只用于压测对照）",
            description = "在请求线程里直接调渠道，发完了才返回。不写库、不进队列，没有不丢不重的保证，也没有重试。"
                    + "拿来和 POST /notify/send 比接口延迟")
    public CommonResult<Void> sendSync(@Valid @RequestBody NotifySendReqVO reqVO) {
        syncSendService.send(reqVO);
        return success(null);
    }
}
