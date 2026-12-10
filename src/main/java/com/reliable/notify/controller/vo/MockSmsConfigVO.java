package com.reliable.notify.controller.vo;

import com.reliable.notify.channel.MockSmsFailKind;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

@Schema(description = "mock 短信渠道配置")
@Data
public class MockSmsConfigVO {

    @Schema(description = "模拟供应商的处理耗时，单位毫秒", example = "50")
    @NotNull(message = "delayMs 不能为空")
    @Min(value = 0, message = "delayMs 不能小于 0")
    @Max(value = 60000, message = "delayMs 不能大于 60000")
    private Long delayMs;

    @Schema(description = "失败率，0.0 ~ 1.0。调成 1 就是 100% 失败，用来测重试和死信", example = "0.0")
    @NotNull(message = "failRate 不能为空")
    @DecimalMin(value = "0.0", message = "failRate 不能小于 0")
    @DecimalMax(value = "1.0", message = "failRate 不能大于 1")
    private Double failRate;

    @Schema(description = "失败时模拟哪种错误：RETRYABLE 可重试（系统繁忙），NON_RETRYABLE 不可重试（号码异常）", example = "RETRYABLE")
    @NotNull(message = "failKind 不能为空")
    private MockSmsFailKind failKind;
}
