package com.reliable.notify.framework.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SwaggerConfig {

    @Bean
    public OpenAPI notifyOpenAPI() {
        return new OpenAPI().info(new Info()
                .title("可靠异步通知服务 API")
                .description("提交一条通知后，系统保证它不丢、不重、失败可重试、可追踪。"
                        + "接口只负责落库并立即返回，发送在后台异步进行")
                .version("0.1.0"));
    }
}
