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
    public ErrorDecoder commonResultErrorDecoder(ObjectMapper objectMapper) {
        return new CommonResultErrorDecoder(objectMapper);
    }
}
