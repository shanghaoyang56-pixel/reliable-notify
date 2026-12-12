package com.reliable.notify.sender.service.quiet;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.LocalTime;

/**
 * 夜间屏蔽的配置。启动时从 application.yml 读入，运行时可以通过 PUT /admin/quiet-hours/config 修改
 */
@Component
@ConfigurationProperties(prefix = "notify.quiet-hours")
public class QuietHoursProperties {

    /**
     * 总开关
     */
    private volatile boolean enabled = true;

    /**
     * 屏蔽时段的开始时间
     */
    private volatile LocalTime start = LocalTime.of(22, 0);

    /**
     * 屏蔽时段的结束时间。可以比开始时间早，例如 22:00 到 08:00，表示跨过午夜的时段
     */
    private volatile LocalTime end = LocalTime.of(8, 0);

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public LocalTime getStart() {
        return start;
    }

    public void setStart(LocalTime start) {
        this.start = start;
    }

    public LocalTime getEnd() {
        return end;
    }

    public void setEnd(LocalTime end) {
        this.end = end;
    }
}
