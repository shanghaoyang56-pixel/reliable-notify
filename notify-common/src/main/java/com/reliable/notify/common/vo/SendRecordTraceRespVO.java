package com.reliable.notify.common.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;

@Schema(description = "一条发送记录和它的完整状态变更历史")
@Data
public class SendRecordTraceRespVO {

    @Schema(description = "记录 ID。人工补偿接口用的就是它", example = "1")
    private Long id;

    @Schema(description = "渠道：EMAIL / SMS", example = "EMAIL")
    private String channel;

    @Schema(description = "接收人", example = "zhangsan@example.com")
    private String receiver;

    @Schema(description = "状态：PENDING / SENDING / SUCCESS / FAILED / DEAD / FILTERED / UNKNOWN", example = "SUCCESS")
    private String status;

    @Schema(description = "实际调用渠道的次数。被限流、夜间屏蔽、被频次规则拦下都不算", example = "4")
    private Integer attempts;

    @Schema(description = "被推迟重投的次数：渠道限流、夜间屏蔽", example = "0")
    private Integer deferCount;

    @Schema(description = "最近一次失败的原因。成功之后不清空", example = "ConnectException：Connection refused")
    private String failReason;

    @Schema(description = "最终发出的内容")
    private String content;

    @Schema(description = "创建时间")
    private LocalDateTime createdAt;

    @Schema(description = "最后更新时间")
    private LocalDateTime updatedAt;

    @Schema(description = "状态变更历史，按时间先后排列")
    private List<SendRecordLogRespVO> logs;
}
