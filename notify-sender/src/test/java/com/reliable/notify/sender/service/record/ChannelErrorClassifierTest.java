package com.reliable.notify.sender.service.record;

import com.reliable.notify.sender.channel.InvalidReceiverException;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.sender.channel.MockSmsProviderException;
import com.reliable.notify.sender.service.template.TemplateRenderException;
import jakarta.mail.MessagingException;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailSendException;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 对应方案里的验收：各种渠道异常被分到可重试还是不可重试
 */
class ChannelErrorClassifierTest {

    private final ChannelErrorClassifier classifier = new ChannelErrorClassifier();

    @Test
    public void testNetworkErrorsAreRetryable() {
        // 超时、连接被拒、域名解析失败：下一秒可能就好了
        assertTrue(classifier.isRetryable(new SocketTimeoutException("Read timed out")));
        assertTrue(classifier.isRetryable(new ConnectException("Connection refused")));
        assertTrue(classifier.isRetryable(new UnknownHostException("smtp.example.com")));
        assertTrue(classifier.isRetryable(new NoRouteToHostException("Network is unreachable")));
    }

    @Test
    public void testNetworkErrorWrappedInAnotherExceptionIsStillRetryable() {
        assertTrue(classifier.isRetryable(new RuntimeException("发送失败", new SocketTimeoutException("Read timed out"))));
    }

    @Test
    public void testExceptionsWithOwnVerdict() {
        // 渠道自己能判断的错误，直接采信它带的标记
        assertTrue(classifier.isRetryable(new MockSmsProviderException(MockSmsFailKind.RETRYABLE, "13800000000")));
        assertFalse(classifier.isRetryable(new MockSmsProviderException(MockSmsFailKind.NON_RETRYABLE, "13800000000")));
        assertFalse(classifier.isRetryable(new InvalidReceiverException("邮箱地址不合法")));
        assertFalse(classifier.isRetryable(new TemplateRenderException("模板变量缺失：dueDate")));
    }

    @Test
    public void testSmtpReturnCode() {
        // 4xx 是「暂时失败」：限流、灰名单，过一会儿再发可能就成功了
        assertTrue(classifier.isRetryable(smtpFailure(421)));
        assertTrue(classifier.isRetryable(smtpFailure(450)));
        // 5xx 是「永久拒绝」：邮箱不存在、地址不合法，重试没有意义
        assertFalse(classifier.isRetryable(smtpFailure(550)));
        assertFalse(classifier.isRetryable(smtpFailure(501)));
    }

    @Test
    public void testMailpitDownIsRetryable() {
        // Mailpit 停掉时，Spring Mail 抛出来的是这个结构：
        // MailSendException → failedMessages → MessagingException → nextException → ConnectException
        MessagingException messagingException = new MessagingException("Could not connect to SMTP host: 127.0.0.1, port: 1025");
        messagingException.setNextException(new ConnectException("Connection refused"));
        Map<Object, Exception> failedMessages = new HashMap<>();
        failedMessages.put(new Object(), messagingException);
        MailSendException mailSendException = new MailSendException(failedMessages);

        assertTrue(classifier.isRetryable(mailSendException));
        // 描述要取最里层、最具体的那个异常，而不是一大串 Spring 的包装文字
        assertEquals("ConnectException：Connection refused", classifier.describe(mailSendException));
    }

    @Test
    public void testSmtpRejectedRecipientIsNotRetryable() {
        Map<Object, Exception> failedMessages = new HashMap<>();
        failedMessages.put(new Object(), smtpFailure(550));
        MailSendException mailSendException = new MailSendException(failedMessages);

        assertFalse(classifier.isRetryable(mailSendException));
    }

    @Test
    public void testMailAuthenticationFailureIsNotRetryable() {
        // 账号密码错了，重试多少次都一样
        assertFalse(classifier.isRetryable(new MailAuthenticationException("535 Authentication failed")));
    }

    @Test
    public void testUnknownExceptionIsRetryable() {
        // 认不出的异常宁可多重试：重试耗尽会进死信队列，不会被悄悄丢掉
        IllegalStateException error = new IllegalStateException("boom");

        assertTrue(classifier.isRetryable(error));
        assertEquals("IllegalStateException：boom", classifier.describe(error));
    }

    @Test
    public void testDescribeUsesOurOwnMessageFirst() {
        InvalidReceiverException error = new InvalidReceiverException("邮箱地址不合法：not-an-email",
                new jakarta.mail.internet.AddressException("Domain contains control or whitespace"));

        assertEquals("InvalidReceiverException：邮箱地址不合法：not-an-email", classifier.describe(error));
    }

    private static SMTPSendFailedException smtpFailure(int returnCode) {
        return new SMTPSendFailedException("RCPT TO", returnCode, "request failed", null, null, null, null);
    }
}
