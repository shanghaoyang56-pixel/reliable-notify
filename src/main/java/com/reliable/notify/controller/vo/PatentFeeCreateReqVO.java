package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.FutureOrPresent;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.time.LocalDate;

@Schema(description = "新增专利年费记录的请求（演示用的业务数据）")
@Data
public class PatentFeeCreateReqVO {

    @Schema(description = "专利号，不能重复", example = "ZL2024-E-005")
    @NotBlank(message = "patentNo 不能为空")
    @Size(max = 64, message = "patentNo 长度不能超过 64")
    private String patentNo;

    @Schema(description = "专利名称", example = "一种柔性显示屏模组")
    @NotBlank(message = "patentName 不能为空")
    @Size(max = 255, message = "patentName 长度不能超过 255")
    private String patentName;

    @Schema(description = "负责人姓名", example = "钱七")
    @NotBlank(message = "ownerName 不能为空")
    @Size(max = 64, message = "ownerName 长度不能超过 64")
    private String ownerName;

    @Schema(description = "负责人邮箱。不填就不发邮件提醒", example = "qianqi@example.com")
    @Size(max = 128, message = "ownerEmail 长度不能超过 128")
    @Pattern(regexp = "^\\s*$|^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", message = "ownerEmail 不是合法的邮箱地址")
    private String ownerEmail;

    @Schema(description = "负责人手机号，11 位。不填就不发短信提醒", example = "13800000005")
    @Size(max = 32, message = "ownerPhone 长度不能超过 32")
    @Pattern(regexp = "^\\s*$|^1\\d{10}$", message = "ownerPhone 必须是 11 位手机号")
    private String ownerPhone;

    @Schema(description = "年费到期日，不能早于今天", example = "2027-01-10")
    @NotNull(message = "dueDate 不能为空")
    @FutureOrPresent(message = "dueDate 不能早于今天")
    private LocalDate dueDate;
}
