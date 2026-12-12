package com.reliable.notify.common.vo;

import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;

@Schema(description = "发送记录")
@Data
public class SendRecordRespVO {

    @Schema(description = "记录 ID", example = "1")
    private Long id;

    @Schema(description = "请求号", example = "0f3c9a1e5b7d4c2a9e6f1b2c3d4e5f60")
    private String requestId;

    @Schema(description = "渠道：EMAIL / SMS", example = "EMAIL")
    private String channel;

    @Schema(description = "接收人", example = "zhangsan@example.com")
    private String receiver;

    @Schema(description = "状态：PENDING / SENDING / SUCCESS / FAILED / DEAD / FILTERED", example = "PENDING")
    private String status;

    @Schema(description = "实际调用渠道的次数", example = "4")
    private Integer attempts;

    @Schema(description = "最近一次失败的原因。成功之后不清空", example = "重试次数耗尽，消息进入死信队列")
    private String failReason;

    @Schema(description = "最后更新时间")
    private LocalDateTime updatedAt;

    public static SendRecordRespVO from(SendRecordDO record) {
        SendRecordRespVO respVO = new SendRecordRespVO();
        respVO.setId(record.getId());
        respVO.setRequestId(record.getRequestId());
        respVO.setChannel(record.getChannel());
        respVO.setReceiver(record.getReceiver());
        respVO.setStatus(record.getStatus());
        respVO.setAttempts(record.getAttempts());
        respVO.setFailReason(record.getFailReason());
        respVO.setUpdatedAt(record.getUpdatedAt());
        return respVO;
    }
}
