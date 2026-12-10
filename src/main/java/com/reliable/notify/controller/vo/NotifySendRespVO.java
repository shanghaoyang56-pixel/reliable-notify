package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;

@Schema(description = "通知发送响应")
@Data
@AllArgsConstructor
public class NotifySendRespVO {

    @Schema(description = "请求号。业务方拿它查询这条通知的状态和链路", example = "0f3c9a1e5b7d4c2a9e6f1b2c3d4e5f60")
    private String requestId;
}
