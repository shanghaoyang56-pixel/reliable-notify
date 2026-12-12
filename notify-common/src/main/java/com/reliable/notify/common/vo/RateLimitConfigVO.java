package com.reliable.notify.common.vo;

import com.reliable.notify.common.Channel;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.util.Map;

/**
 * 渠道限流的配置，查询接口的返回值。
 * 修改不通过接口，在 Nacos 配置中心里改（notify-sender.yaml 的 notify.rate-limit 一节），所以这里没有参数校验注解；
 * 取值是否合法由发送服务在读配置的时候校验，见发送服务的 RateLimitProperties
 */
@Schema(description = "渠道限流当前生效的配置")
@Data
public class RateLimitConfigVO {

    @Schema(description = "总开关。关掉之后所有渠道都不限流", example = "true")
    private Boolean enabled;

    @Schema(description = "每个渠道的限流规则。没有出现在这里的渠道不限流",
            example = "{\"EMAIL\": {\"rate\": 50, \"intervalMs\": 1000}, \"SMS\": {\"rate\": 20, \"intervalMs\": 1000}}")
    private Map<Channel, RuleVO> rules;

    @Schema(description = "一个渠道的限流规则")
    @Data
    public static class RuleVO {

        @Schema(description = "一个时间窗口内最多发多少条", example = "20")
        private Long rate;

        @Schema(description = "时间窗口的长度，单位毫秒", example = "1000")
        private Long intervalMs;
    }
}
