package com.reliable.notify.api;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 接入服务的启动类：发送接口、本地消息表、Outbox 转发器、链路查询
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.api", "com.reliable.notify.common"})
// 转发器靠 @Scheduled 定时扫 outbox 表
@EnableScheduling
// 数据访问层现在整个放在 notify-common 里（见那个模块的 pom），所以扫的是它的包。下一阶段「数据所有权」会按归属拆回各服务
@MapperScan("com.reliable.notify.common.dal.mysql")
public class ApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiApplication.class, args);
    }
}
