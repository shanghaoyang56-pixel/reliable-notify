package com.reliable.notify.sender.channel;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.MockSmsFailKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MockSmsChannelHandlerTest {

    private final MockSmsProperties properties = MockSmsProperties.withDefaults();
    private final MockSmsChannelHandler handler = new MockSmsChannelHandler();

    @BeforeEach
    void setUp() {
        // 单元测试里不等待
        properties.setDelayMs(0);
        ReflectionTestUtils.setField(handler, "properties", properties);
    }

    @Test
    public void testSendOkWhenFailRateIsZero() {
        properties.setFailRate(0.0);

        assertDoesNotThrow(() -> handler.send(message("13800000000")));
    }

    @Test
    public void testRetryableFailure() {
        properties.setFailRate(1.0);
        properties.setFailKind(MockSmsFailKind.RETRYABLE);

        MockSmsProviderException ex = assertThrows(MockSmsProviderException.class,
                () -> handler.send(message("13800000000")));

        assertTrue(ex.isRetryable());
        assertTrue(ex.getMessage().contains("isp.SYSTEM_ERROR"));
    }

    @Test
    public void testNonRetryableFailure() {
        properties.setFailRate(1.0);
        properties.setFailKind(MockSmsFailKind.NON_RETRYABLE);

        MockSmsProviderException ex = assertThrows(MockSmsProviderException.class,
                () -> handler.send(message("13800000000")));

        assertFalse(ex.isRetryable());
        assertTrue(ex.getMessage().contains("isv.MOBILE_NUMBER_ILLEGAL"));
    }

    @Test
    public void testInvalidPhoneIsNotRetryable() {
        // 失败率是 0 也不行：号码本身不合法，在调用供应商之前就拦下来
        properties.setFailRate(0.0);

        for (String phone : new String[]{"12345", "23800000001", "1380000000", "138000000012", "abc", ""}) {
            InvalidReceiverException ex = assertThrows(InvalidReceiverException.class, () -> handler.send(message(phone)),
                    "手机号 " + phone + " 应该被判为不合法");
            assertFalse(ex.isRetryable());
        }
    }

    @Test
    public void testChannel() {
        assertEquals(Channel.SMS, handler.channel());
    }

    @Test
    public void testSentCountCountsOnlySuccessfulSends() {
        // 发送计数用来对账「没有一条记录被发送超过一次」：只数成功的，失败的不算
        properties.setFailRate(0.0);
        handler.send(message("13800000001"));
        handler.send(message("13800000001"));
        handler.send(message("13800000002"));

        assertEquals(2, handler.sentCount("13800000001"));
        assertEquals(1, handler.sentCount("13800000002"));
        assertEquals(0, handler.sentCount("13800000003"), "没发过的手机号是 0");
        assertEquals(Map.of("13800000001", 2, "13800000002", 1), handler.sentCounts());

        // 失败的发送不计数
        properties.setFailRate(1.0);
        properties.setFailKind(MockSmsFailKind.RETRYABLE);
        assertThrows(MockSmsProviderException.class, () -> handler.send(message("13800000002")));
        assertEquals(1, handler.sentCount("13800000002"));

        // 清空
        handler.resetSentCounts();
        assertEquals(Map.of(), handler.sentCounts());
    }

    private static SendMessage message(String phone) {
        return new SendMessage(1L, "request-1", phone, "", "【专利平台】您好");
    }
}
