package com.reliable.notify.common.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Schema(description = "一条通知的全链路")
@Data
public class NotifyTraceRespVO {

    /**
     * missingParts 里可能出现的值：发送记录和状态变更历史没取到
     */
    public static final String MISSING_RECORDS = "records";

    /**
     * missingParts 里可能出现的值：发送服务写的延迟投递消息没取到
     */
    public static final String MISSING_SEND_OUTBOX = "sendOutbox";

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

    @Schema(description = "接入服务写的 outbox 消息。提交时有一条；MQ 或数据库出故障、消息被重新投递时可以看到它的重试次数")
    private List<OutboxTraceRespVO> outbox;

    @Schema(description = "发送服务写的延迟投递消息：被渠道限流或夜间屏蔽推迟、人工补偿、SENDING 超时重发时各写一条。"
            + "单体时它们和上面那些在同一张表里，拆分后发送服务只能写自己的表。"
            + "发送服务不可用时取不到这一部分，是 null，missingParts 里会有 sendOutbox")
    private List<OutboxTraceRespVO> sendOutbox;

    @Schema(description = "每个接收人一条的发送记录，带完整的状态变更历史。"
            + "发送服务不可用时取不到这一部分，是 null（不是空列表），missingParts 里会有 records")
    private List<SendRecordTraceRespVO> records;

    @Schema(description = "没取到的部分，取值是 records（发送记录和状态变更历史）和 sendOutbox（发送服务写的延迟投递消息）。"
            + "发送服务不可用时接口照样返回接入服务自己的那一部分，这里列出缺了什么；数据齐全时是空列表",
            example = "[\"records\", \"sendOutbox\"]")
    private List<String> missingParts;
}
