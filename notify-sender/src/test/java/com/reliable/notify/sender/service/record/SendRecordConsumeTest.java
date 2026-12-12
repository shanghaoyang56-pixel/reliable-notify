package com.reliable.notify.sender.service.record;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.common.Channel;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.sender.channel.MockSmsProperties;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import jakarta.annotation.Resource;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.internet.MimeMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.net.ConnectException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
class SendRecordConsumeTest extends IntegrationTestBase {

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
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private MockSmsProperties mockSmsProperties;
    @Resource
    private RateLimitProperties rateLimitProperties;
    /**
     * 用来看频次去重在 Redis 里实际记了哪些发送记录
     */
    @Resource
    private RedissonClient redissonClient;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void mockMimeMessage() {
        when(mailSender.createMimeMessage()).thenAnswer(invocation -> new MimeMessage((Session) null));
    }

    @AfterEach
    void cleanTables() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
        // 把 mock 短信和渠道限流恢复成默认值，不影响后面的用例
        mockSmsProperties.setDelayMs(50);
        mockSmsProperties.setFailRate(0.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.RETRYABLE);
        rateLimitProperties.setEnabled(true);
        Map<Channel, RateLimitProperties.Rule> rules = new EnumMap<>(Channel.class);
        rules.put(Channel.EMAIL, rule(50, 1000));
        rules.put(Channel.SMS, rule(20, 1000));
        rateLimitProperties.setRules(rules);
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
        // 发出去的内容是渲染过的。模板自带的文字和参数里的中文都必须是对的：
        // 模板文字来自初始化脚本，脚本要是被按错误的字符集执行，这里就会是乱码
        assertTrue(record.getContent().startsWith("您好 张三"), record.getContent());
        assertTrue(record.getContent().contains("某种电池"));
        assertTrue(record.getContent().contains("2027-01-10"));
        assertTrue(record.getContent().contains("请及时缴费"), record.getContent());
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
    // 频次去重。短信模板的规则：同一个手机号 24 小时内最多发 3 条
    // ====================================

    @Test
    void testFourthSmsToSameReceiverIsFiltered() {
        String phone = "13800000011";
        List<String> requestIds = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            String requestId = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
            requestIds.add(requestId);
            // 不抛异常 = 确认消费。被拦下是正常结果，不该让 RocketMQ 重试
            assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(requestId, "k")));
        }

        // 前三条正常发出
        for (int i = 0; i < 3; i++) {
            SendRecordDO record = record(requestIds.get(i), phone);
            assertEquals("SUCCESS", record.getStatus());
            assertEquals(1, record.getAttempts());
        }
        // 第四条被拦下：没有调用渠道
        SendRecordDO filtered = record(requestIds.get(3), phone);
        assertEquals("FILTERED", filtered.getStatus());
        assertEquals(0, filtered.getAttempts(), "被频次去重拦下的记录还没有调用过渠道");
        assertTrue(filtered.getFailReason().contains("频次去重"), filtered.getFailReason());
        assertEquals(List.of("PENDING", "SENDING", "FILTERED"), toStatuses(filtered.getId()));

        // 别的手机号有自己的名额
        String other = insertRequest("SMS", SMS_TEMPLATE, List.of("13800000012"));
        sendRecordService.consume(new OutboxPayload(other, "k"));
        assertEquals("SUCCESS", record(other, "13800000012").getStatus());
    }

    @Test
    void testFailedSmsDoesNotUseUpFrequencyQuota() {
        String phone = "13800000013";
        // mock 短信不可重试地失败：这两条都是 FAILED
        mockSmsProperties.setFailRate(1.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.NON_RETRYABLE);
        for (int i = 0; i < 2; i++) {
            String requestId = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
            sendRecordService.consume(new OutboxPayload(requestId, "k"));
            assertEquals("FAILED", record(requestId, phone).getStatus());
        }

        // 渠道恢复。前两条没有真正发到用户手上，不该占名额：接下来 3 条都成功，第 4 条才被拦
        mockSmsProperties.setFailRate(0.0);
        List<String> requestIds = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            String requestId = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
            requestIds.add(requestId);
            sendRecordService.consume(new OutboxPayload(requestId, "k"));
        }
        for (int i = 0; i < 3; i++) {
            assertEquals("SUCCESS", record(requestIds.get(i), phone).getStatus());
        }
        assertEquals("FILTERED", record(requestIds.get(3), phone).getStatus());
    }

    @Test
    void testRedeliveryIsNotFilteredByItsOwnFailedAttempts() {
        // 同一条通知重试时走的还是同一段逻辑。失败的尝试如果占着名额不放，
        // 三条通知各失败一次就把名额用光了，重新投递时会被误判成「发得太频繁」
        List<String> phones = List.of("13800000021", "13800000022", "13800000023");
        List<String> requestIds = new ArrayList<>();
        mockSmsProperties.setFailRate(1.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.RETRYABLE);
        for (String phone : phones) {
            String requestId = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
            requestIds.add(requestId);
            String id = requestId;
            // 抛异常 = 让 RocketMQ 稍后重新投递
            assertThrows(RetryableSendException.class, () -> sendRecordService.consume(new OutboxPayload(id, "k")));
        }

        // 渠道恢复，RocketMQ 把三条消息各重新投递一次：名额在失败时已经还回去了，三条都应该发出去
        mockSmsProperties.setFailRate(0.0);
        for (int i = 0; i < phones.size(); i++) {
            sendRecordService.consume(new OutboxPayload(requestIds.get(i), "k"));
            SendRecordDO record = record(requestIds.get(i), phones.get(i));
            assertEquals("SUCCESS", record.getStatus(), "手机号 " + phones.get(i));
            assertEquals(2, record.getAttempts());
        }
    }

    // ====================================
    // 渠道限流
    // ====================================

    @Test
    void testRateLimitedSmsIsDeferredInsteadOfFailed() {
        // 短信限流调成 1 条 / 分钟
        rateLimitProperties.setRules(Map.of(Channel.SMS, rule(1, 60_000)));
        String first = insertRequest("SMS", SMS_TEMPLATE, List.of("13900000001"));
        String second = insertRequest("SMS", SMS_TEMPLATE, List.of("13900000002"));

        // 第二条拿不到令牌，但不抛异常：被限流不是发送失败，不占 RocketMQ 的重试次数
        assertDoesNotThrow(() -> {
            sendRecordService.consume(new OutboxPayload(first, "k"));
            sendRecordService.consume(new OutboxPayload(second, "k"));
        });

        assertEquals("SUCCESS", record(first, "13900000001").getStatus());
        SendRecordDO deferred = record(second, "13900000002");
        assertEquals("PENDING", deferred.getStatus(), "被限流的记录应该退回 PENDING");
        assertEquals(0, deferred.getAttempts(), "被限流的记录还没有调用过渠道");
        assertEquals(1, deferred.getDeferCount());
        assertTrue(deferred.getFailReason().contains("渠道限流"), deferred.getFailReason());
        assertEquals(List.of("PENDING", "SENDING", "PENDING"), toStatuses(deferred.getId()));

        // 退回 PENDING 的同时写了一条 outbox 消息：只针对这一条记录，而且要过一会儿才会被转发器投递
        OutboxMessageDO firstRetry = outboxOf(second);
        assertEquals("NEW", firstRetry.getStatus());
        assertTrue(firstRetry.getNextRetryAt().isAfter(LocalDateTime.now()), "这条 outbox 消息的投递时间应该在未来");
        assertTrue(firstRetry.getPayload().contains("\"recordId\":" + deferred.getId()));

        // 延迟消息被重新投递，令牌还没恢复：再次推迟。每次推迟都写一条新的 outbox 消息，
        // 而且等得比上一次久（指数退避），不至于每过一两秒就回来抢一次令牌
        sendRecordService.consume(new OutboxPayload(second, "k"));
        assertEquals(2, record(second, "13900000002").getDeferCount());
        assertEquals(0, record(second, "13900000002").getAttempts());
        List<OutboxMessageDO> retries = outboxMessageMapper.selectList(
                Wrappers.lambdaQuery(OutboxMessageDO.class)
                        .eq(OutboxMessageDO::getRequestId, second)
                        .orderByAsc(OutboxMessageDO::getId));
        assertEquals(2, retries.size());
        // outbox 的投递时间只精确到秒：第一次等 1~2 秒、第二次等 2~4 秒，落在同一秒里是正常的，但不能更早
        assertFalse(retries.get(1).getNextRetryAt().isBefore(retries.get(0).getNextRetryAt()),
                "第二次推迟应该等得更久，至少不会更早。第一次：" + retries.get(0).getNextRetryAt()
                        + "，第二次：" + retries.get(1).getNextRetryAt());
    }

    private OutboxMessageDO outboxOf(String requestId) {
        return outboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId));
    }

    @Test
    void testRetriesOfOneSmsCountOnlyOnceInFrequencyDedup() {
        // 一条短信先后经历了：被限流推迟 2 次、渠道失败 3 次、最后成功。
        // 调用了 4 次渠道，但它是同一条发送记录，在频次去重里只能占 1 个名额。
        // 如果每投递一次就多算一次（4 次），这个手机号 3 条的额度就被一条短信用光了
        String phone = "13800000061";
        String requestId = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
        OutboxPayload payload = new OutboxPayload(requestId, "k");

        // 1. 被限流推迟 2 次：没有调用渠道，也不占名额
        rateLimitProperties.setRules(Map.of(Channel.SMS, rule(1, 60_000)));
        String warmUp = insertRequest("SMS", SMS_TEMPLATE, List.of("13800000062"));
        sendRecordService.consume(new OutboxPayload(warmUp, "k"));
        assertEquals("SUCCESS", record(warmUp, "13800000062").getStatus());
        for (int i = 1; i <= 2; i++) {
            sendRecordService.consume(payload);
            assertEquals("PENDING", record(requestId, phone).getStatus(), "第 " + i + " 次被推迟");
            assertEquals(0, record(requestId, phone).getAttempts());
            assertEquals(Set.of(), countedIdsOf(phone), "被推迟的这一次没有调用渠道，不该占名额");
        }

        // 2. 限流放开，渠道却一直可重试地失败：3 次都让 RocketMQ 重新投递
        rateLimitProperties.setRules(Map.of(Channel.SMS, rule(100, 1000)));
        mockSmsProperties.setFailRate(1.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.RETRYABLE);
        for (int i = 1; i <= 3; i++) {
            assertThrows(RetryableSendException.class, () -> sendRecordService.consume(payload));
            assertEquals(i, record(requestId, phone).getAttempts());
            assertEquals(Set.of(), countedIdsOf(phone), "失败的通知没有发出去，名额还回去了");
        }

        // 3. 渠道恢复，第 4 次投递成功：占 1 个名额，而不是 4 个
        mockSmsProperties.setFailRate(0.0);
        sendRecordService.consume(payload);
        SendRecordDO record = record(requestId, phone);
        assertEquals("SUCCESS", record.getStatus());
        assertEquals(4, record.getAttempts());
        assertEquals(Set.of(String.valueOf(record.getId())), countedIdsOf(phone), "重试了 3 次，名额只占 1 个");

        // 4. 额度没有被重试用光：这个手机号还能再收到 2 条别的短信，第 3 条才被拦
        List<String> others = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            String other = insertRequest("SMS", SMS_TEMPLATE, List.of(phone));
            others.add(other);
            sendRecordService.consume(new OutboxPayload(other, "k"));
        }
        assertEquals("SUCCESS", record(others.get(0), phone).getStatus());
        assertEquals("SUCCESS", record(others.get(1), phone).getStatus());
        assertEquals("FILTERED", record(others.get(2), phone).getStatus());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static RateLimitProperties.Rule rule(long rate, long intervalMs) {
        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(rate);
        rule.setIntervalMs(intervalMs);
        return rule;
    }

    /**
     * @return 这个手机号在频次去重的窗口里，占了名额的发送记录 ID
     */
    private Set<String> countedIdsOf(String phone) {
        return new HashSet<>(redissonClient.<String>getScoredSortedSet(
                "notify:dedup:" + SMS_TEMPLATE + ":" + phone, StringCodec.INSTANCE).readAll());
    }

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
