package com.reliable.notify.scheduler;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 定时服务的启动类：到期提醒扫描、过期数据清理
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.scheduler", "com.reliable.notify.common"})
// 提醒扫描和过期数据清理靠 @Scheduled 定时触发
@EnableScheduling
// 这个服务只有 patent_fee 一张表：提醒任务读它、演示用的「新增年费记录」接口写它。别的表它的数据库账号没有权限
@MapperScan("com.reliable.notify.scheduler.dal.mysql")
// 调用别的服务（接入服务、发送服务）的 Feign 客户端在 scheduler.client 包下
@EnableFeignClients(basePackages = "com.reliable.notify.scheduler.client")
public class SchedulerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchedulerApplication.class, args);
    }
}
