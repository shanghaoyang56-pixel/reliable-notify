package com.reliable.notify.common.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalTime;

/**
 * 夜间屏蔽的配置，查询接口的返回值。
 * 修改不通过接口，在 Nacos 配置中心里改（notify-sender.yaml 的 notify.quiet-hours 一节），所以这里没有参数校验注解
 */
@Schema(description = "夜间屏蔽当前生效的配置")
@Data
public class QuietHoursConfigVO {

    @Schema(description = "总开关", example = "true")
    private Boolean enabled;

    @Schema(description = "屏蔽时段的开始时间，格式 HH:mm", example = "22:00")
    private LocalTime start;

    @Schema(description = "屏蔽时段的结束时间，格式 HH:mm。可以比开始时间早，例如 22:00 到 08:00 表示跨过午夜", example = "08:00")
    private LocalTime end;
}
