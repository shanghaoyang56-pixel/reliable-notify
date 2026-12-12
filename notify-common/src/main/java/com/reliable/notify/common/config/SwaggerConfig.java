package com.reliable.notify.common.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 接口文档。拆分之后每个服务各有一份，标题里带上服务名，打开的时候分得清是哪一个服务的
 */
@Configuration
public class SwaggerConfig {

    @Value("${spring.application.name:reliable-notify}")
    private String applicationName;

    @Bean
    public OpenAPI notifyOpenAPI() {
        return new OpenAPI().info(new Info()
                .title("可靠异步通知服务 · " + applicationName)
                .description("提交一条通知后，系统保证它不丢、不重、失败可重试、可追踪。"
                        + "接入接口只负责落库并立即返回，发送在后台异步进行。"
                        + "这是其中一个服务的接口文档，地址栏里的端口就是它自己的端口")
                .version("0.1.0"));
    }
}
