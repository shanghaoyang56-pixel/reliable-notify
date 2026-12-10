package com.reliable.notify.framework.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class ClockConfig {

    /**
     * 统一从这里取「现在是什么时候」，用到它的地方是提醒任务和夜间屏蔽。
     * 平时就是系统时钟；测试里可以把它换成固定时间的 Clock，不用等某个钟点才跑用例
     */
    @Bean
    public Clock clock() {
        return Clock.systemDefaultZone();
    }
}
