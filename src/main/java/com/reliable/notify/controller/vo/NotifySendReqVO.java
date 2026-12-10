package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.List;
import java.util.Map;

@Schema(description = "通知发送请求")
@Data
public class NotifySendReqVO {

    @Schema(description = "业务键，由业务方保证唯一，例如「业务ID:提醒类型:日期」。同一个 bizKey 只会被受理一次",
            example = "patent-fee:1001:2026-12-10")
    @NotBlank(message = "bizKey 不能为空")
    @Size(max = 128, message = "bizKey 长度不能超过 128")
    private String bizKey;

    @Schema(description = "模板编码，见 notify_template 表", example = "PATENT_FEE_DUE_EMAIL")
    @NotBlank(message = "templateCode 不能为空")
    private String templateCode;

    @Schema(description = "接收人列表：邮箱 / 手机号 / 用户ID，取决于模板对应的渠道", example = "[\"zhangsan@example.com\"]")
    @NotEmpty(message = "receivers 不能为空")
    private List<@NotBlank(message = "接收人不能为空") String> receivers;

    @Schema(description = "模板变量，用来替换模板里的 ${var} 占位符",
            example = "{\"name\": \"张三\", \"patentName\": \"某种电池\", \"dueDate\": \"2027-01-10\"}")
    private Map<String, Object> params;
}
