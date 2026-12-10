package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;

@Schema(description = "这个请求对应的其中一条 outbox 消息")
@Data
public class OutboxTraceRespVO {

    @Schema(description = "outbox 消息 ID", example = "1")
    private Long id;

    @Schema(description = "NEW 待投递，SENT 已投递", example = "SENT")
    private String status;

    @Schema(description = "投递失败次数", example = "0")
    private Integer retryCount;

    @Schema(description = "消息体（JSON）")
    private String payload;

    @Schema(description = "创建时间")
    private LocalDateTime createdAt;

    @Schema(description = "最后更新时间")
    private LocalDateTime updatedAt;
}
