package com.reliable.notify.controller.vo;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.time.LocalTime;

@Schema(description = "夜间屏蔽配置")
@Data
public class QuietHoursConfigVO {

    @Schema(description = "总开关", example = "true")
    @NotNull(message = "enabled 不能为空")
    private Boolean enabled;

    @Schema(description = "屏蔽时段的开始时间，格式 HH:mm", example = "22:00")
    @NotNull(message = "start 不能为空")
    private LocalTime start;

    @Schema(description = "屏蔽时段的结束时间，格式 HH:mm。可以比开始时间早，例如 22:00 到 08:00 表示跨过午夜", example = "08:00")
    @NotNull(message = "end 不能为空")
    private LocalTime end;
}
