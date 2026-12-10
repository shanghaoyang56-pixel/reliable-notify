package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Schema(description = "一条通知的全链路")
@Data
public class NotifyTraceRespVO {

    @Schema(description = "请求号", example = "0f3c9a1e5b7d4c2a9e6f1b2c3d4e5f60")
    private String requestId;

    @Schema(description = "业务键", example = "patent-fee:1001:2026-12-10")
    private String bizKey;

    @Schema(description = "模板编码", example = "PATENT_FEE_DUE_EMAIL")
    private String templateCode;

    @Schema(description = "渠道：EMAIL / SMS", example = "EMAIL")
    private String channel;

    @Schema(description = "接收人列表", example = "[\"zhangsan@example.com\"]")
    private List<String> receivers;

    @Schema(description = "模板变量")
    private Map<String, Object> params;

    @Schema(description = "提交时间")
    private LocalDateTime createdAt;

    @Schema(description = "对应的 outbox 消息。正常提交有一条，人工补偿、SENDING 超时重发会再多出几条")
    private List<OutboxTraceRespVO> outbox;

    @Schema(description = "每个接收人一条的发送记录，带完整的状态变更历史")
    private List<SendRecordTraceRespVO> records;
}
