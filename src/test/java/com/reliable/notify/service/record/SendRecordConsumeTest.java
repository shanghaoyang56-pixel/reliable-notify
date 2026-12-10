package com.reliable.notify.service.record;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.MysqlIntegrationTestBase;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import com.reliable.notify.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.dal.mysql.SendRecordMapper;
import com.reliable.notify.service.outbox.OutboxPayload;
import jakarta.annotation.Resource;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.internet.MimeMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.net.ConnectException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 消费状态机 + 真实 MySQL 的集成测试。对应方案第 2 周的验收：同一条消息投递两次只发一次。
 *
 * 渠道处理器用真的（地址校验、mock 短信的失败率都会真的执行），只把邮件渠道最外层的 JavaMailSender 换成 Mock，
 * 所以这里不会真的去连 Mailpit
 */
@Tag("mysql")
// 关掉后台任务（间隔调到 1 小时），NameServer 指向一个没人监听的端口：这里直接调用 consume，不经过 MQ
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
class SendRecordConsumeTest extends MysqlIntegrationTestBase {

    private static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";
    private static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";
    private static final String RECEIVER = "zhangsan@example.com";

    /**
     * 邮件渠道最外层的依赖换成 Mock
     */
    @MockitoBean
    private JavaMailSender mailSender;

    @Resource
    private SendRecordService sendRecordService;
    @Resource
    private SendRecordTransitionService transitionService;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void mockMimeMessage() {
        when(mailSender.createMimeMessage()).thenAnswer(invocation -> new MimeMessage((Session) null));
    }

    @AfterEach
    void cleanTables() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        notifyRequestMapper.delete(null);
    }

    // ====================================
    // 幂等
    // ====================================

    @Test
    void testDeliverTwiceSendsOnlyOnce() {
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of(RECEIVER));
        OutboxPayload payload = new OutboxPayload(requestId, "patent-fee:1:2026-12-10");

        sendRecordService.consume(payload);
        // 同一条消息被重复投递：可能是转发器重发，也可能是消费者确认之前重启
        sendRecordService.consume(payload);

        // 邮件只发了一封
        verify(mailSender, times(1)).send(any(MimeMessage.class));
        SendRecordDO record = record(requestId, RECEIVER);
        assertEquals("SUCCESS", record.getStatus());
        assertEquals(1, record.getAttempts());
        // 发出去的内容是渲染过的
        assertTrue(record.getContent().contains("张三"));
        assertTrue(record.getContent().contains("某种电池"));
        assertTrue(record.getContent().contains("2027-01-10"));
        // 状态变更历史只有三条：第二次投递看到 SUCCESS 直接跳过，没有留下任何痕迹
        assertEquals(List.of("PENDING", "SENDING", "SUCCESS"), toStatuses(record.getId()));
    }

    @Test
    void testOnlyOneThreadCanClaimARecord() throws Exception {
        // 8 个线程同时想把同一条 PENDING 记录改成 SENDING，条件更新保证只有一个能成功
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of(RECEIVER));
        Long recordId = transitionService.createPendingRecord(requestId, "EMAIL", RECEIVER).getId();
        int threadCount = 8;
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            List<Future<Integer>> futures = new java.util.ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit((Callable<Integer>) () -> {
                    barrier.await();
                    return sendRecordMapper.markSending(recordId);
                }));
            }
            int winners = 0;
            for (Future<Integer> future : futures) {
                winners += future.get();
            }

            assertEquals(1, winners);
            SendRecordDO record = sendRecordMapper.selectById(recordId);
            assertEquals("SENDING", record.getStatus());
            assertEquals(1, record.getAttempts());
        } finally {
            executor.shutdownNow();
        }
    }

    // ====================================
    // 失败分类
    // ====================================

    @Test
    void testRetryableFailureStaysPendingThenSucceedsAfterChannelRecovers() {
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of(RECEIVER));
        OutboxPayload payload = new OutboxPayload(requestId, "patent-fee:1:2026-12-10");
        // 模拟 Mailpit 宕机
        doThrow(mailpitDown()).when(mailSender).send(any(MimeMessage.class));

        // 抛异常 = 告诉 RocketMQ「稍后重新投递」
        assertThrows(RetryableSendException.class, () -> sendRecordService.consume(payload));

        SendRecordDO record = record(requestId, RECEIVER);
        assertEquals("PENDING", record.getStatus());
        assertEquals(1, record.getAttempts());
        assertTrue(record.getFailReason().contains("ConnectException"));
        assertEquals(List.of("PENDING", "SENDING", "PENDING"), toStatuses(record.getId()));

        // 渠道恢复后，RocketMQ 重新投递同一条消息，这次成功了
        doNothing().when(mailSender).send(any(MimeMessage.class));
        sendRecordService.consume(payload);

        record = record(requestId, RECEIVER);
        assertEquals("SUCCESS", record.getStatus());
        assertEquals(2, record.getAttempts());
        assertEquals(List.of("PENDING", "SENDING", "PENDING", "SENDING", "SUCCESS"), toStatuses(record.getId()));
    }

    @Test
    void testInvalidAddressMarksFailedWithoutRetry() {
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of("not-an-email"));

        // 不抛异常 = 确认消费，不浪费重试次数
        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(requestId, "k")));

        verify(mailSender, never()).send(any(MimeMessage.class));
        SendRecordDO record = record(requestId, "not-an-email");
        assertEquals("FAILED", record.getStatus());
        assertEquals(1, record.getAttempts());
        assertTrue(record.getFailReason().contains("邮箱地址不合法"));
        assertEquals(List.of("PENDING", "SENDING", "FAILED"), toStatuses(record.getId()));
    }

    @Test
    void testOnlyTheFailingReceiverIsAffected() {
        // 一个请求两个接收人：一个地址不合法，一个正常。正常的照常发出，不合法的直接 FAILED
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of("ok@example.com", "not-an-email"));

        sendRecordService.consume(new OutboxPayload(requestId, "k"));

        assertEquals("SUCCESS", record(requestId, "ok@example.com").getStatus());
        assertEquals("FAILED", record(requestId, "not-an-email").getStatus());
    }

    @Test
    void testMissingTemplateVariableMarksFailed() {
        // 模板里用到了 ${name}，请求里没有带
        String requestId = insertRequest("EMAIL", EMAIL_TEMPLATE, List.of(RECEIVER), Map.of("patentName", "某种电池", "dueDate", "2027-01-10"));

        sendRecordService.consume(new OutboxPayload(requestId, "k"));

        verify(mailSender, never()).send(any(MimeMessage.class));
        SendRecordDO record = record(requestId, RECEIVER);
        assertEquals("FAILED", record.getStatus());
        assertTrue(record.getFailReason().contains("模板变量缺失：name"));
    }

    // ====================================
    // 短信渠道
    // ====================================

    @Test
    void testSmsChannel() {
        // mock 短信默认失败率是 0
        String okRequestId = insertRequest("SMS", SMS_TEMPLATE, List.of("13800000000"));
        sendRecordService.consume(new OutboxPayload(okRequestId, "k"));
        assertEquals("SUCCESS", record(okRequestId, "13800000000").getStatus());

        // 手机号不合法：调用供应商之前就拦下来，标 FAILED
        String badRequestId = insertRequest("SMS", SMS_TEMPLATE, List.of("12345"));
        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(badRequestId, "k")));
        SendRecordDO badRecord = record(badRequestId, "12345");
        assertEquals("FAILED", badRecord.getStatus());
        assertTrue(badRecord.getFailReason().contains("手机号不合法"));
    }

    // ====================================
    // 辅助方法
    // ====================================

    private String insertRequest(String channel, String templateCode, List<String> receivers) {
        return insertRequest(channel, templateCode, receivers, Map.of("name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10"));
    }

    private String insertRequest(String channel, String templateCode, List<String> receivers, Map<String, Object> params) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode(templateCode);
        request.setChannel(channel);
        request.setReceivers(toJson(receivers));
        request.setParams(toJson(params));
        notifyRequestMapper.insert(request);
        return requestId;
    }

    private SendRecordDO record(String requestId, String receiver) {
        SendRecordDO record = sendRecordMapper.selectOne(Wrappers.lambdaQuery(SendRecordDO.class)
                .eq(SendRecordDO::getRequestId, requestId)
                .eq(SendRecordDO::getReceiver, receiver));
        assertTrue(record != null, "找不到发送记录：" + requestId + " / " + receiver);
        return record;
    }

    /**
     * @return 这条记录的状态变更历史（只取每次变更后的状态），按时间先后排列
     */
    private List<String> toStatuses(Long recordId) {
        return sendRecordLogMapper.selectList(Wrappers.lambdaQuery(SendRecordLogDO.class)
                        .eq(SendRecordLogDO::getRecordId, recordId)
                        .orderByAsc(SendRecordLogDO::getId))
                .stream().map(SendRecordLogDO::getToStatus).toList();
    }

    /**
     * Mailpit 停掉时 Spring Mail 抛出的异常结构
     */
    private static MailSendException mailpitDown() {
        MessagingException messagingException = new MessagingException("Could not connect to SMTP host: 127.0.0.1, port: 1025");
        messagingException.setNextException(new ConnectException("Connection refused"));
        Map<Object, Exception> failedMessages = new HashMap<>();
        failedMessages.put(new Object(), messagingException);
        return new MailSendException(failedMessages);
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
