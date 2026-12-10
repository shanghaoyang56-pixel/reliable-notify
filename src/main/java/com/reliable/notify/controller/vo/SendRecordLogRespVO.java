package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;

@Schema(description = "发送记录的一次状态变更")
@Data
public class SendRecordLogRespVO {

    @Schema(description = "变更前状态。记录第一次创建时为空", example = "SENDING")
    private String fromStatus;

    @Schema(description = "变更后状态", example = "SUCCESS")
    private String toStatus;

    @Schema(description = "说明：失败原因、第几次重试、由谁触发", example = "发送成功")
    private String detail;

    @Schema(description = "发生时间")
    private LocalDateTime createdAt;
}
