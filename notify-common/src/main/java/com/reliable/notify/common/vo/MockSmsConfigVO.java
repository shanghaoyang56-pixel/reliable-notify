package com.reliable.notify.common.vo;

import com.reliable.notify.common.MockSmsFailKind;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

/**
 * mock 短信渠道的配置，查询接口的返回值。
 * 修改不通过接口，在 Nacos 配置中心里改（notify-sender.yaml 的 notify.channel.mock-sms 一节），所以这里没有参数校验注解
 */
@Schema(description = "mock 短信渠道当前生效的配置")
@Data
public class MockSmsConfigVO {

    @Schema(description = "模拟供应商的处理耗时，单位毫秒", example = "50")
    private Long delayMs;

    @Schema(description = "失败率，0.0 ~ 1.0。调成 1 就是 100% 失败，用来测重试和死信", example = "0.0")
    private Double failRate;

    @Schema(description = "失败时模拟哪种错误：RETRYABLE 可重试（系统繁忙），NON_RETRYABLE 不可重试（号码异常）", example = "RETRYABLE")
    private MockSmsFailKind failKind;
}
