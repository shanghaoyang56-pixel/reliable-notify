package com.reliable.notify.scheduler.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.CommonResultErrorDecoder;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.test.cluster.FeignTestClients;
import com.reliable.notify.test.cluster.StubServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 定时服务调接入服务用的 Feign 接口，对着接入服务实际返回的格式测一遍。
 *
 * 走的是真的 Feign 客户端（一样的编码器、解码器、错误翻译器），只是对端换成了一个假的 HTTP 服务，响应内容用接入服务那边的响应类生成。
 * 拆分时这里出过一次错：返回类型写成了 CommonResult<String>，而接入服务返回的是 {requestId: ...}，
 * 提醒第一次提交成功时反而解码失败。当时这个接口在单元测试里是整个被 Mock 掉的，所以只有跨进程的链路测试才暴露出来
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
    void testSendDecodesTheRequestIdTheApiReturns() throws Exception {
        api.on("POST", "/notify/send", 200, json(CommonResult.success(new NotifySendRespVO("req-123"))));

        NotifySendReqVO reqVO = new NotifySendReqVO();
        reqVO.setBizKey("patent-fee:1:ahead-7:T:2026-12-19");
        reqVO.setTemplateCode("T");
        reqVO.setReceivers(List.of("a@example.com"));
        reqVO.setParams(Map.of("name", "张三"));
        CommonResult<NotifySendRespVO> result = client.send(reqVO);

        assertEquals(0, result.getCode());
        assertEquals("req-123", result.getData().getRequestId());
        // 发出去的请求体就是接入服务的接口要的格式
        Map<?, ?> sent = MAPPER.readValue(api.lastBody("POST", "/notify/send"), Map.class);
        assertEquals("patent-fee:1:ahead-7:T:2026-12-19", sent.get("bizKey"));
        assertEquals("T", sent.get("templateCode"));
        assertEquals(List.of("a@example.com"), sent.get("receivers"));
    }

    @Test
    void testDuplicateBizKeyComesBackAsServiceExceptionWithCode409() throws Exception {
        // 接入服务对重复的业务键回答 409，body 是统一的 CommonResult。要翻译成带业务码的 ServiceException，扫描才能把它算作「重复」
        api.on("POST", "/notify/send", 409, json(CommonResult.error(409, "重复的通知请求")));

        ServiceException ex = assertThrows(ServiceException.class, () -> client.send(new NotifySendReqVO()));

        assertEquals(ErrorCode.BIZ_KEY_DUPLICATE.getCode(), ex.getCode());
        assertEquals("重复的通知请求", ex.getMessage());
    }

    @Test
    void testOtherBusinessErrorsKeepTheirCode() throws Exception {
        // 例如模板不存在
        api.on("POST", "/notify/send", 404, json(CommonResult.error(404, "模板不存在：NO_SUCH_TEMPLATE")));

        ServiceException ex = assertThrows(ServiceException.class, () -> client.send(new NotifySendReqVO()));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
    }

    @Test
    void testNonCommonResultErrorsAreNotMistakenForBusinessErrors() {
        // 接入服务整个挂了、网关返回一个 HTML 错误页：不能翻译成业务错误，调用方要知道这是「对方不可用」
        api.on("POST", "/notify/send", 503, "<html>Service Unavailable</html>");

        Exception ex = assertThrows(Exception.class, () -> client.send(new NotifySendReqVO()));

        // 是 Feign 自己的异常，不是 ServiceException
        assertEquals(false, ex instanceof ServiceException);
        assertInstanceOf(feign.FeignException.class, ex);
    }

    @Test
    void testTemplatesDecodesTheList() throws Exception {
        api.on("GET", "/internal/notify/templates", 200,
                json(CommonResult.success(List.of(new TemplateInfo("T_SMS", "SMS"), new TemplateInfo("T_EMAIL", "EMAIL")))));

        List<TemplateInfo> templates = client.templates(List.of("T_SMS", "T_EMAIL")).getData();

        assertEquals("T_SMS", templates.get(0).code());
        assertEquals("SMS", templates.get(0).channel());
        assertEquals("T_EMAIL", templates.get(1).code());
    }

    @Test
    void testTriggerCleanupSendsTheParametersAsJson() throws Exception {
        api.on("POST", "/internal/retention/cleanup", 200, json(CommonResult.success(true)));

        LocalDateTime cutoff = LocalDateTime.of(2026, 12, 1, 3, 30);
        CommonResult<Boolean> result = client.triggerCleanup(new RetentionCleanupRequest(cutoff, 500, 20, 10));

        assertEquals(true, result.getData());
        // 截止时间按 ISO 格式传过去，对端能原样读回来
        Map<?, ?> sent = MAPPER.readValue(api.lastBody("POST", "/internal/retention/cleanup"), Map.class);
        assertEquals("2026-12-01T03:30:00", sent.get("cutoff"));
        assertEquals(500, sent.get("batchSize"));
        assertEquals(20, sent.get("maxBatches"));
        assertEquals(10, sent.get("batchIntervalMs"));
    }

    private static String json(Object value) throws JsonProcessingException {
        return MAPPER.writeValueAsString(value);
    }
}
