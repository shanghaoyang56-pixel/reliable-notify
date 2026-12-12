package com.reliable.notify.common.rpc;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 服务之间调用时错误翻译的单元测试：被调方用 CommonResult 回答的业务错误，要原样变成调用方能按业务码处理的异常
 */
class CommonResultErrorDecoderTest {

    private final CommonResultErrorDecoder decoder = new CommonResultErrorDecoder(new ObjectMapper());

    @Test
    void testBusinessErrorKeepsCodeAndMessage() {
        // 接入服务对重复的业务键回答 409。定时服务要靠这个业务码把它算作「重复」而不是「失败」
        ServiceException ex = assertInstanceOf(ServiceException.class, decoder.decode("methodKey",
                response(409, "{\"code\":409,\"msg\":\"重复的通知请求\"}")));

        assertEquals(ErrorCode.BIZ_KEY_DUPLICATE.getCode(), ex.getCode());
        assertEquals("重复的通知请求", ex.getMessage());
    }

    @Test
    void testNotFoundKeepsTheDetailedMessage() {
        ServiceException ex = assertInstanceOf(ServiceException.class, decoder.decode("methodKey",
                response(404, "{\"code\":404,\"msg\":\"模板不存在：NO_SUCH_TEMPLATE\"}")));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        assertEquals("模板不存在：NO_SUCH_TEMPLATE", ex.getMessage());
    }

    @Test
    void testBodyThatIsNotCommonResultFallsBackToFeignDefaults() {
        // 网关返回的 HTML 错误页之类：按 Feign 默认的方式处理，调用方把它当成「对方不可用」
        Exception ex = decoder.decode("methodKey", response(503, "<html>Service Unavailable</html>"));

        assertInstanceOf(feign.FeignException.class, ex);
    }

    @Test
    void testEmptyBodyFallsBackToFeignDefaults() {
        Exception ex = decoder.decode("methodKey", response(500, ""));

        assertInstanceOf(feign.FeignException.class, ex);
        assertTrue(ex.getMessage().contains("500"), "Feign 默认的异常信息里带着状态码：" + ex.getMessage());
    }

    @Test
    void testChineseIsReadAsUtf8() {
        ServiceException ex = assertInstanceOf(ServiceException.class, decoder.decode("methodKey",
                response(400, "{\"code\":400,\"msg\":\"ownerPhone 必须是 11 位手机号\"}")));

        assertEquals("ownerPhone 必须是 11 位手机号", ex.getMessage());
    }

    private static Response response(int status, String body) {
        return Response.builder()
                .status(status)
                .reason("test")
                .request(Request.create(Request.HttpMethod.GET, "http://notify-api/internal/x",
                        Collections.emptyMap(), null, new RequestTemplate()))
                .headers(Map.of("Content-Type", java.util.List.of("application/json;charset=UTF-8")))
                .body(body.getBytes(StandardCharsets.UTF_8))
                .build();
    }
}
