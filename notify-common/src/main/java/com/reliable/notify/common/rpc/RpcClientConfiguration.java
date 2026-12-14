package com.reliable.notify.common.rpc;

import com.fasterxml.jackson.databind.ObjectMapper;
import feign.codec.ErrorDecoder;
import org.springframework.context.annotation.Bean;

/**
 * 服务之间调用的 Feign 客户端共用的配置。在每个 @FeignClient 上用 configuration 指进来，不要加 @Configuration：
 * 加了它就成了全局配置，会影响这个服务里所有对外的 HTTP 客户端
 */
public class RpcClientConfiguration {
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name="notify.auth.enabled", matchIfMissing=true)
    public feign.RequestInterceptor serviceIdentity(
            @org.springframework.beans.factory.annotation.Value("${NOTIFY_JWT_KEY}") String key,
            @org.springframework.beans.factory.annotation.Value("${spring.application.name}") String service) {
        var access = new com.reliable.notify.security.NotifyAccess(key);
        return request -> request.header("Authorization", "Bearer " + access.issue(service,
                com.reliable.notify.security.NotifyAccess.Role.SERVICE));
    }

    @Bean
    public ErrorDecoder commonResultErrorDecoder(ObjectMapper objectMapper) {
        return new CommonResultErrorDecoder(objectMapper);
    }
}
