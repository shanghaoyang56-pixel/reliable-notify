package com.reliable.notify.sender;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 发送服务的启动类：消费 MQ、渠道、幂等状态机、限流、频次去重、夜间屏蔽、死信与人工补偿
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.sender", "com.reliable.notify.common"})
// SENDING 超时检查靠 @Scheduled 定时跑
@EnableScheduling
// 这个服务只能读写自己的表（send_record、send_record_log、send_outbox），别的服务的表它的数据库账号没有权限
@MapperScan("com.reliable.notify.sender.dal.mysql")
// 调用别的服务（接入服务）的 Feign 客户端在 sender.client 包下
@EnableFeignClients(basePackages = "com.reliable.notify.sender.client")
public class SenderApplication {

    public static void main(String[] args) {
        SpringApplication.run(SenderApplication.class, args);
    }
}
