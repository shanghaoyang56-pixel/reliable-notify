package com.reliable.notify.sender;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 发送服务的启动类：消费 MQ、渠道、幂等状态机、限流、频次去重、夜间屏蔽、死信与人工补偿
 */
@SpringBootApplication(scanBasePackages = {"com.reliable.notify.sender", "com.reliable.notify.common"})
// SENDING 超时检查靠 @Scheduled 定时跑
@EnableScheduling
// 数据访问层现在整个放在 notify-common 里（见那个模块的 pom），所以扫的是它的包。下一阶段「数据所有权」会按归属拆回各服务
@MapperScan("com.reliable.notify.common.dal.mysql")
public class SenderApplication {

    public static void main(String[] args) {
        SpringApplication.run(SenderApplication.class, args);
    }
}
