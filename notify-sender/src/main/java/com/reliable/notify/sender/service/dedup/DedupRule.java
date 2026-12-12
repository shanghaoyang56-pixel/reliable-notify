package com.reliable.notify.sender.service.dedup;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * 频次去重规则，存在 notify_template.dedup_rule 里，例如 {"windowMinutes":60,"maxCount":3}
 *
 * @param windowMinutes 时间窗口的长度，单位分钟
 * @param maxCount      窗口内最多发几条
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record DedupRule(int windowMinutes, int maxCount) {

    public long windowMillis() {
        return windowMinutes * 60_000L;
    }
}
