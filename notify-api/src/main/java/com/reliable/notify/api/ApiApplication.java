package com.reliable.notify.api;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 接入服务的启动类：发送接口、本地消息表、Outbox 转发器、链路查询
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.api", "com.reliable.notify.common"})
// 转发器靠 @Scheduled 定时扫 outbox 表
@EnableScheduling
// 这个服务只能读写自己的表（notify_request、outbox_message、notify_template），别的服务的表它的数据库账号没有权限
@MapperScan("com.reliable.notify.api.dal.mysql")
// 调用别的服务（发送服务）的 Feign 客户端在 api.client 包下
@EnableFeignClients(basePackages = "com.reliable.notify.api.client")
public class ApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiApplication.class, args);
    }
}
