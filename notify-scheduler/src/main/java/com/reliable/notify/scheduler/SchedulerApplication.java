package com.reliable.notify.scheduler;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 定时服务的启动类：到期提醒扫描、过期数据清理
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.scheduler", "com.reliable.notify.common"})
// 提醒扫描和过期数据清理靠 @Scheduled 定时触发
@EnableScheduling
// 数据访问层现在整个放在 notify-common 里（见那个模块的 pom），所以扫的是它的包。下一阶段「数据所有权」会按归属拆回各服务
@MapperScan("com.reliable.notify.common.dal.mysql")
public class SchedulerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchedulerApplication.class, args);
    }
}
