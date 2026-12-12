package com.reliable.notify.sender.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.CommonResultErrorDecoder;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.test.cluster.FeignTestClients;
import com.reliable.notify.test.cluster.StubServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 发送服务调接入服务用的 Feign 接口，对着接入服务实际返回的格式测一遍。
 * 走的是真的 Feign 客户端，只是对端换成了一个假的 HTTP 服务，响应内容用公共的消息体和响应类生成（见 FeignTestClients）
 */
class NotifyApiClientContractTest {

        /** 和 Spring Boot 给服务用的配置一致，生成出来的响应和线上的是同一个格式 */
    private static final ObjectMapper MAPPER = Jackson2ObjectMapperBuilder.json().build();

    private StubServer api;
    private NotifyApiClient client;

    @BeforeEach
    void setUp() throws Exception {
        api = StubServer.start();
        client = FeignTestClients.create(NotifyApiClient.class, api.baseUrl(), new CommonResultErrorDecoder(MAPPER));
    }

    @AfterEach
    void tearDown() {
        api.close();
    }

    @Test
    void testPayloadDecodesEverythingNeededToSend() throws Exception {
        // 接入服务返回的消息体和它写进 outbox 的是同一个类
        OutboxPayload payload = new OutboxPayload("r1", "b1", 7L, "SMS", "T", List.of("13800000000"),
                Map.of("name", "张三"), new OutboxPayload.Template("", "您好 ${name}", false, null));
        api.on("GET", "/internal/notify/requests/r1/payload", 200, json(CommonResult.success(payload)));

        OutboxPayload decoded = client.payload("r1").getData();

        assertTrue(decoded.isComplete(), "经过一次 JSON 往返，内容还在，发送服务拿到就能发");
        assertEquals(payload, decoded);
        assertEquals(1, api.calls("GET", "/internal/notify/requests/r1/payload"));
    }

    @Test
    void testUnknownRequestComesBackAsNotFound() throws Exception {
        api.on("GET", "/internal/notify/requests/gone/payload", 404, json(CommonResult.error(404, "通知请求不存在：gone")));

        ServiceException ex = assertThrows(ServiceException.class, () -> client.payload("gone"));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
    }

    @Test
    void testTemplateDecodesTheWholeTemplate() throws Exception {
        TemplateDetail template = new TemplateDetail("T", "SMS", "", "【专利平台】您好 ${name}", false, null);
        api.on("GET", "/internal/notify/templates/T", 200, json(CommonResult.success(template)));

        TemplateDetail decoded = client.template("T").getData();

        assertEquals(template, decoded);
        assertEquals("【专利平台】您好 ${name}", decoded.content());
    }

    private static String json(Object value) throws JsonProcessingException {
        return MAPPER.writeValueAsString(value);
    }
}
