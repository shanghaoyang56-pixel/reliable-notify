package com.reliable.notify.sender.service.internal;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.sender.client.NotifyApiClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.ResourceAccessException;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 发送服务和接入服务打交道那一层的单元测试：接入服务的回答有没有被正确翻译
 */
@ExtendWith(MockitoExtension.class)
class NotifyApiGatewayTest {

    @Mock
    private NotifyApiClient notifyApiClient;

    private NotifyApiGateway gateway;

    private final OutboxPayload payload = new OutboxPayload("r1", "b1", null, "SMS", "T",
            List.of("13800000000"), Map.of("name", "张三"), new OutboxPayload.Template("", "您好 ${name}", false, null));

    @BeforeEach
    void setUp() {
        gateway = new NotifyApiGateway();
        ReflectionTestUtils.setField(gateway, "notifyApiClient", notifyApiClient);
    }

    @Test
    void testPayloadIsUnwrapped() {
        when(notifyApiClient.payload("r1")).thenReturn(CommonResult.success(payload));

        assertSame(payload, gateway.payloadOf("r1"));
    }

    @Test
    void testBusinessErrorIsTurnedIntoServiceExceptionWithTheSameCode() {
        // 接入服务回答「请求不存在」：业务码和提示原样带过来，调用方可以按业务码分情况处理
        when(notifyApiClient.payload("r1")).thenReturn(CommonResult.error(404, "通知请求不存在：r1"));

        ServiceException ex = assertThrows(ServiceException.class, () -> gateway.payloadOf("r1"));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        assertEquals("通知请求不存在：r1", ex.getMessage());
    }

    @Test
    void testConnectionProblemIsPassedThroughAsIs() {
        // 连不上、超时：Feign 抛的是 RuntimeException，这里不拦，由调用方决定怎么翻译
        when(notifyApiClient.payload("r1")).thenThrow(new ResourceAccessException("I/O error"));

        assertThrows(ResourceAccessException.class, () -> gateway.payloadOf("r1"));
    }

    @Test
    void testIncompletePayloadIsRejected() {
        // 接入服务本该返回完整的消息体。万一不完整，不能拿它去发（发了也是错的），当故障处理
        when(notifyApiClient.payload("r1")).thenReturn(CommonResult.success(new OutboxPayload("r1", "b1", null)));

        assertThrows(IllegalStateException.class, () -> gateway.payloadOf("r1"));
    }

    @Test
    void testMissingBodyIsRejected() {
        when(notifyApiClient.payload("r1")).thenReturn(CommonResult.success(null));

        assertThrows(IllegalStateException.class, () -> gateway.payloadOf("r1"));
    }

    @Test
    void testNoAnswerAtAllIsRejected() {
        when(notifyApiClient.payload("r1")).thenReturn(null);

        assertThrows(IllegalStateException.class, () -> gateway.payloadOf("r1"));
    }

    @Test
    void testTemplateIsUnwrapped() {
        TemplateDetail template = new TemplateDetail("T", "SMS", "", "您好", false, null);
        when(notifyApiClient.template("T")).thenReturn(CommonResult.success(template));

        assertSame(template, gateway.templateOf("T"));
    }

    @Test
    void testUnavailableKeepsTheCauseOutAndGivesAClearMessage() {
        ResourceAccessException cause = new ResourceAccessException("I/O error: Connection refused");

        ServiceException ex = NotifyApiGateway.unavailable("取回这条通知的内容", cause);

        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        assertEquals("接入服务暂时不可用，没法取回这条通知的内容，请稍后重试", ex.getMessage());
    }
}
