package com.reliable.notify.controller.vo;

import com.reliable.notify.channel.Channel;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.util.Map;

@Schema(description = "渠道限流配置")
@Data
public class RateLimitConfigVO {

    @Schema(description = "总开关。关掉之后所有渠道都不限流", example = "true")
    @NotNull(message = "enabled 不能为空")
    private Boolean enabled;

    @Schema(description = "每个渠道的限流规则。没有出现在这里的渠道不限流",
            example = "{\"EMAIL\": {\"rate\": 50, \"intervalMs\": 1000}, \"SMS\": {\"rate\": 20, \"intervalMs\": 1000}}")
    @Valid
    private Map<Channel, RuleVO> rules;

    @Schema(description = "一个渠道的限流规则")
    @Data
    public static class RuleVO {

        @Schema(description = "一个时间窗口内最多发多少条", example = "20")
        @NotNull(message = "rate 不能为空")
        @Min(value = 1, message = "rate 不能小于 1")
        private Long rate;

        @Schema(description = "时间窗口的长度，单位毫秒", example = "1000")
        @NotNull(message = "intervalMs 不能为空")
        @Min(value = 100, message = "intervalMs 不能小于 100")
        private Long intervalMs;
    }
}
