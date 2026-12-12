package com.reliable.notify.test.cluster;

import com.fasterxml.jackson.databind.ObjectMapper;
import feign.Feign;
import org.springframework.boot.autoconfigure.http.HttpMessageConverters;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.cloud.openfeign.support.SpringDecoder;
import org.springframework.cloud.openfeign.support.SpringEncoder;
import org.springframework.cloud.openfeign.support.SpringMvcContract;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.cloud.openfeign.support.ResponseEntityDecoder;

/**
 * 测试里造一个真的 Feign 客户端，指向一个假的地址。
 *
 * 服务里声明的 Feign 接口（方法、路径、返回类型）和对端接口实际返回的 JSON 是两份独立的声明，改了其中一边另一边不会报编译错误。
 * 单元测试里 Feign 接口通常整个被 Mock 掉，这类不一致就漏过去了（拆分时真出过：定时服务把发送接口的返回类型写成 CommonResult<String>，
 * 对端实际返回的是 {requestId: ...}，结果提醒第一次提交成功时反而解码失败）。
 * 用这个类造出来的客户端走的是和运行时一样的编码器、解码器、错误翻译器，配合 {@link StubServer} 给出的响应，测的就是线上的格式
 */
public final class FeignTestClients {

    private FeignTestClients() {
    }

    /**
     * 造一个指向 baseUrl 的 Feign 客户端，装配方式和服务里 @FeignClient 用的一致（Spring MVC 的注解约定），
     * 错误翻译器也用服务里配的那个。它定义在 notify-common 里，而这个模块不能依赖 notify-common（common 的测试又依赖这个模块），
     * 所以由调用方传进来
     *
     * @param errorDecoder 和服务里 RpcClientConfiguration 配的一样：把对端返回的业务错误翻译成 ServiceException
     */
    public static <T> T create(Class<T> apiType, String baseUrl, feign.codec.ErrorDecoder errorDecoder) {
        // 用 Spring 的 Jackson2ObjectMapperBuilder 来建 ObjectMapper：它的默认配置和 Spring Boot 给服务用的那一份一致
        // （比如日期时间写成 ISO 字符串，而不是裸 ObjectMapper 的数组）。线上是什么格式，这里就按什么格式收发
        ObjectMapper objectMapper = Jackson2ObjectMapperBuilder.json()
                // Spring Boot 的 JacksonAutoConfiguration 会关掉这个开关（日期时间写成 ISO 字符串），spring-web 自己的 builder 不管它
                .featuresToDisable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
        org.springframework.beans.factory.ObjectFactory<HttpMessageConverters> converters =
                () -> new HttpMessageConverters(new MappingJackson2HttpMessageConverter(objectMapper));
        return Feign.builder()
                .contract(new SpringMvcContract())
                .encoder(new SpringEncoder(converters))
                .decoder(new ResponseEntityDecoder(new SpringDecoder(converters)))
                .errorDecoder(errorDecoder)
                .target(apiType, baseUrl);
    }

    /**
     * 同上，不带错误翻译器：对端返回 4xx / 5xx 时抛的是 Feign 自己的异常
     */
    public static <T> T create(Class<T> apiType, String baseUrl) {
        return create(apiType, baseUrl, new feign.codec.ErrorDecoder.Default());
    }
}
