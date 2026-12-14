package com.reliable.notify.sender.service.record;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.Messages;
import com.reliable.notify.sender.channel.MockSmsChannelHandler;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.sender.channel.MockSmsProperties;
import com.reliable.notify.sender.client.NotifyApiClient;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import io.micrometer.core.instrument.MeterRegistry;
import com.reliable.notify.sender.service.outbox.SendOutboxWriter;
import org.springframework.transaction.support.TransactionTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.client.ResourceAccessException;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 死信、人工补偿、SENDING 超时 + 真实 MySQL 的集成测试。
 * （链路查询接口原来也在这里测，拆分后它属于接入服务，用例见 notify-api 的 NotifyTraceApiTest）
 * 这里用短信渠道，mock 短信处理器不需要任何外部依赖
 *
 * 拆分后人工补偿和超时重发要重新投递这条通知，而它的内容在接入服务那里（通知请求和模板都归接入服务）。
 * 所以这两种情况会多一次到接入服务的调用，用例里用一个 Mock 的客户端顶替；接入服务不可用时的表现也有用例
 */
@Tag("mysql")
// 基类里夜间屏蔽是关着的；这里再打开同步对照接口，验证它不写库、不进队列
@SpringBootTest(properties = {
        "notify.send-record.stale-check-interval-ms=3600000",
        "notify.review.enabled=true",
        "notify.compare.sync-endpoint-enabled=true",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class SendRecordStateTest extends IntegrationTestBase {

    private static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";
    private static final String PHONE = "13800000000";

    @Resource
    private MockMvc mockMvc;
    @Resource
    private SenderMetrics metrics;
    @Resource
    private MeterRegistry meters;
    @Resource
    private TransactionTemplate transactions;
    @Resource
    private SendOutboxWriter writer;

    @Test
    void metricsCountOnlyCommittedChangesAndSeparateScheduledWork() {
        OutboxPayload source = message(PHONE);
        var created = meters.counter("notify.sender.transitions", "from", "NEW", "to", "DEAD");
        double before = created.count();
        transactions.executeWithoutResult(tx -> {
            transitionService.createMissingDeadRecord(source.requestId(), "SMS", PHONE);
            tx.setRollbackOnly();
        });
        assertEquals(before, created.count());
        sendRecordService.markDead(source);
        assertEquals(before + 1, created.count());
        writer.insert(source, null);
        writer.insert(source, java.time.LocalDateTime.now().plusDays(1));
        metrics.refresh();
        assertEquals(1.0, meters.get("notify.sender.records.dead").gauge().value());
        assertEquals(1.0, meters.get("notify.sender.outbox.ready").gauge().value());
        assertEquals(1.0, meters.get("notify.sender.outbox.delayed").gauge().value());
        assertTrue(meters.get("notify.sender.snapshot.timestamp.seconds").gauge().value() > 0);
    }
    @Resource
    private SendRecordService sendRecordService;
    @Resource
    private SendRecordTransitionService transitionService;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;
    @Resource
    private MockSmsProperties mockSmsProperties;
    @Resource
    private MockSmsChannelHandler mockSmsChannelHandler;

    /**
     * 到接入服务取消息体的那次调用，接入服务不在测试进程里，用 Mock 顶替。
     * 它手里有的消息体就是下面 payloads 里登记的那些（模拟「这些请求在接入服务那里提交过」）
     */
    @MockitoBean
    private NotifyApiClient notifyApiClient;

    private final Map<String, OutboxPayload> payloads = new HashMap<>();

    @BeforeEach
    void standInForTheApiService() {
        when(notifyApiClient.payload(anyString())).thenAnswer(invocation -> {
            OutboxPayload payload = payloads.get((String) invocation.getArgument(0));
            // 单体时请求不存在的话补偿照样往下走（bizKey 为空）。现在没有消息体就没法重新投递，接入服务会回答 404
            return payload != null ? CommonResult.success(payload) : CommonResult.error(404, "通知请求不存在");
        });
        // 同步对照接口要的模板
        when(notifyApiClient.template(SMS_TEMPLATE)).thenReturn(CommonResult.success(Messages.templateDetail(SMS_TEMPLATE)));
    }

    @AfterEach
    void cleanUp() {
        clearTables("send_record_log", "send_record", "send_outbox");
        // 把 mock 短信的配置恢复成默认值，不影响后面的用例
        mockSmsProperties.setDelayMs(50);
        mockSmsProperties.setFailRate(0.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.RETRYABLE);
    }

    // ====================================
    // 死信
    // ====================================

    @Test
    void missingRecordCanBeRetriedAfterDuplicateDeadLetters() {
        OutboxPayload original = message(PHONE);
        sendRecordService.markDead(original);
        sendRecordService.markDead(original);
        SendRecordDO record = sendRecordMapper.selectOne(Wrappers.lambdaQuery(SendRecordDO.class)
                .eq(SendRecordDO::getRequestId, original.requestId()));
        assertEquals("DEAD", record.getStatus());
        assertEquals(0, record.getAttempts());
        assertEquals("DEAD", lastLog(record).getToStatus());
        assertEquals(1L, sendRecordLogMapper.selectCount(Wrappers.lambdaQuery(SendRecordLogDO.class)
                .eq(SendRecordLogDO::getRecordId, record.getId())).longValue());
        sendRecordService.retryDeadRecord(record.getId());
        assertEquals("PENDING", reload(record).getStatus());
        sendOutboxOf(original.requestId());
    }

    @Test
    void testMarkDeadOnlyTouchesRecordsNotYetFinal() {
        OutboxPayload message = message(PHONE, "13800000001", "13800000002");
        String requestId = message.requestId();
        // 一条还在等重试，一条发送中，一条已经成功
        SendRecordDO pending = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        SendRecordDO sending = transitionService.createPendingRecord(requestId, "SMS", "13800000001");
        transitionService.markSending(sending.getId(), requestId);
        SendRecordDO success = transitionService.createPendingRecord(requestId, "SMS", "13800000002");
        int attempt = transitionService.markSending(success.getId(), requestId);
        transitionService.markSuccess(success.getId(), requestId, attempt);

        sendRecordService.markDead(new OutboxPayload(requestId, "k"));

        assertEquals("DEAD", reload(pending).getStatus());
        assertEquals("DEAD", reload(sending).getStatus());
        // 已经成功的不动
        assertEquals("SUCCESS", reload(success).getStatus());
        // 进死信的记录留下一句说明，等人工补偿
        assertTrue(reload(pending).getFailReason().contains("死信"));
        assertEquals("DEAD", lastLog(pending).getToStatus());
    }

    // ====================================
    // 人工补偿
    // ====================================

    @Test
    void testRetryDeadRecordResetsAndWritesOutbox() throws Exception {
        OutboxPayload message = message(PHONE);
        String requestId = message.requestId();
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        sendRecordService.markDead(new OutboxPayload(requestId, "k"));

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("PENDING"));

        // 状态从 DEAD 回到 PENDING，并且重新写了一条只针对这条记录的投递消息（在发送服务自己的 send_outbox 里）
        SendRecordDO reloaded = reload(record);
        assertEquals("PENDING", reloaded.getStatus());
        assertEquals("", reloaded.getFailReason());
        assertTrue(lastLog(record).getDetail().contains("人工补偿"));
        SendOutboxMessageDO outbox = sendOutboxOf(requestId);
        assertEquals("NEW", outbox.getStatus());
        OutboxPayload redelivery = Messages.stored(outbox);
        assertEquals(record.getId(), redelivery.recordId(), "只针对被补偿的这一条记录");
        // 重新投递的消息和当初提交的是同一条通知：内容取自接入服务保存的消息体
        assertEquals(message.template(), redelivery.template());
        assertEquals(List.of(PHONE), redelivery.receivers());

        // 补偿消息被消费：这次渠道是好的，发送成功
        sendRecordService.consume(redelivery);
        assertEquals("SUCCESS", reload(record).getStatus());

        // 已经不是 DEAD 了，再补偿一次会被拒绝
        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));
    }

    @Test
    void testRetryRejectsRecordThatIsNotDead() throws Exception {
        OutboxPayload message = message(PHONE);
        SendRecordDO record = transitionService.createPendingRecord(message.requestId(), "SMS", PHONE);

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.msg").value("只有 DEAD 状态的记录可以人工补偿，当前状态：PENDING"));
    }

    @Test
    void testRetryRecordNotFound() throws Exception {
        mockMvc.perform(post("/admin/records/{id}/retry", 99999999L))
                .andExpect(status().isNotFound());
    }

    @Test
    void testRetryAnswers503WhenTheApiIsDown() throws Exception {
        // 重新投递要有这条通知的内容，它在接入服务那里。接入服务连不上时补偿做不成：
        // 明确回答 503「稍后重试」，记录保持 DEAD，等接入服务恢复后再补偿
        OutboxPayload message = message(PHONE);
        SendRecordDO record = transitionService.createPendingRecord(message.requestId(), "SMS", PHONE);
        sendRecordService.markDead(new OutboxPayload(message.requestId(), "k"));
        when(notifyApiClient.payload(anyString())).thenThrow(new ResourceAccessException("I/O error: Connection refused"));

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value(503))
                .andExpect(jsonPath("$.msg").value("接入服务暂时不可用，没法取回这条通知的内容，请稍后重试"));

        assertEquals("DEAD", reload(record).getStatus(), "没补偿成，状态不变");
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue(), "也没有写出重新投递的消息");
    }

    @Test
    void testRetryAnswers404WhenTheRequestNoLongerExistsInTheApi() throws Exception {
        // 通知请求在接入服务那里已经没有了（正常情况下不会发生：系统不删通知请求）。没有内容就没法重发
        OutboxPayload message = message(PHONE);
        SendRecordDO record = transitionService.createPendingRecord(message.requestId(), "SMS", PHONE);
        sendRecordService.markDead(new OutboxPayload(message.requestId(), "k"));
        payloads.clear();

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isNotFound());

        assertEquals("DEAD", reload(record).getStatus());
    }

    // ====================================
    // SENDING 超时
    // ====================================

    @Test
    void acceptedSmsSurvivesMissingSuccessWrite() {
        OutboxPayload source = message(PHONE);
        SendRecordDO row = transitionService.createPendingRecord(source.requestId(), "SMS", PHONE);
        transitionService.markSending(row.getId(), source.requestId());
        int before = mockSmsChannelHandler.sentCount(PHONE);
        var send = new com.reliable.notify.sender.channel.SendMessage(row.getId(), source.requestId(), PHONE, "", "test");
        mockSmsChannelHandler.send(send);
        // 模拟受理之后中断，故意不执行 markSuccess。再次调用相同供应商键也只记一次。
        mockSmsChannelHandler.send(send);
        assertEquals(before + 1, mockSmsChannelHandler.sentCount(PHONE));
        age(row);
        when(notifyApiClient.payload(anyString())).thenThrow(new ResourceAccessException("offline"));
        sendRecordService.resetStaleSending(2);
        assertEquals("SUCCESS", reload(row).getStatus());
        assertTrue(lastLog(row).getDetail().contains("回执"));
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue());
    }

    private void age(SendRecordDO row) {
        sendRecordMapper.update(null, Wrappers.lambdaUpdate(SendRecordDO.class)
                .eq(SendRecordDO::getId, row.getId())
                .set(SendRecordDO::getUpdatedAt, LocalDateTime.now().minusMinutes(10)));
    }

    @Test
    void staleMailRequiresEvidenceAndCannotBeResolvedTwice() throws Exception {
        for (boolean accepted : new boolean[]{true, false}) {
            String request = message(PHONE).requestId();
            var row = transitionService.createPendingRecord(request, "EMAIL", "review@example.com");
            int attempt = transitionService.markSending(row.getId(), request);
            age(row);
            sendRecordService.resetStaleSending(2);
            assertEquals("UNKNOWN", reload(row).getStatus());
            var error = com.reliable.notify.common.ServiceException.class;
            org.junit.jupiter.api.Assertions.assertThrows(error,
                    () -> transitionService.resolveUnknown(row.getId(), attempt, accepted, " "));
            org.junit.jupiter.api.Assertions.assertThrows(error,
                    () -> transitionService.resolveUnknown(row.getId(), attempt + 1, accepted, "ticket"));
            metrics.refresh();
            assertEquals(1.0, meters.get("notify.sender.records.unknown").gauge().value());
            mockMvc.perform(post("/admin/records/{id}/resolve", row.getId())
                    .param("attempt", Integer.toString(attempt)).param("accepted", Boolean.toString(accepted))
                    .contentType("text/plain").content("ticket-123")).andExpect(status().isOk());
            assertEquals(accepted ? "SUCCESS" : "DEAD", reload(row).getStatus());
            assertTrue(lastLog(row).getDetail().contains("ticket-123"));
            org.junit.jupiter.api.Assertions.assertThrows(error,
                    () -> transitionService.resolveUnknown(row.getId(), attempt, !accepted, "ticket"));
        }
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue());
    }

    @Test
    void testStaleSendingIsResetAndRepublished() {
        OutboxPayload message = message(PHONE, "13800000001");
        String requestId = message.requestId();
        SendRecordDO stale = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        transitionService.markSending(stale.getId(), requestId);
        SendRecordDO fresh = transitionService.createPendingRecord(requestId, "SMS", "13800000001");
        transitionService.markSending(fresh.getId(), requestId);
        // 把 stale 的更新时间拨到 10 分钟前：模拟消费者在发送途中崩溃，之后再也没回来
        sendRecordMapper.update(null, Wrappers.lambdaUpdate(SendRecordDO.class)
                .eq(SendRecordDO::getId, stale.getId())
                .set(SendRecordDO::getUpdatedAt, LocalDateTime.now().minusMinutes(10)));

        int reset = sendRecordService.resetStaleSending(2);

        assertEquals(1, reset);
        // 超时的那条：重置为 PENDING，并重新写了一条投递消息
        SendRecordDO reloaded = reload(stale);
        assertEquals("PENDING", reloaded.getStatus());
        assertTrue(reloaded.getFailReason().contains("疑似消费者在发送途中崩溃"));
        OutboxPayload redelivery = Messages.stored(sendOutboxOf(requestId));
        assertEquals(stale.getId(), redelivery.recordId());
        // 刚开始发送的那条不受影响
        assertEquals("SENDING", reload(fresh).getStatus());
    }

    @Test
    void testStaleSendingIsLeftForTheNextRoundWhenTheApiIsDown() {
        // 接入服务连不上：取不到这条通知的内容，这一条这一轮不重置（记录还是 SENDING，下一轮还会被查出来，不会漏）。
        // 别的记录不受影响，定时任务也不会因此抛异常
        OutboxPayload message = message(PHONE, "13800000001");
        String requestId = message.requestId();
        SendRecordDO stale = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        transitionService.markSending(stale.getId(), requestId);
        sendRecordMapper.update(null, Wrappers.lambdaUpdate(SendRecordDO.class)
                .eq(SendRecordDO::getId, stale.getId())
                .set(SendRecordDO::getUpdatedAt, LocalDateTime.now().minusMinutes(10)));
        when(notifyApiClient.payload(anyString())).thenThrow(new ResourceAccessException("I/O error: Connection refused"));

        assertEquals(0, sendRecordService.resetStaleSending(2));
        assertEquals("SENDING", reload(stale).getStatus(), "接入服务不可用时不重置");
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue());

        // 接入服务恢复后，下一轮照常重置并重新投递。
        // 用 doReturn 而不是 when(...)：when 里会先调用一次这个方法，旧的桩还在，会直接把异常抛出来
        doReturn(CommonResult.success(message)).when(notifyApiClient).payload(anyString());
        assertEquals(1, sendRecordService.resetStaleSending(2));
        assertEquals("PENDING", reload(stale).getStatus());
        assertEquals(stale.getId(), Messages.stored(sendOutboxOf(requestId)).recordId());
    }

    // ====================================
    // 接口：mock 短信配置查询、同步对照
    // ====================================

    @Test
    void testMockSmsConfigApi() throws Exception {
        // 配置变了（运行时是 Nacos 推下来的，这里直接改），接口返回的就是当前生效的那一份
        mockSmsProperties.setDelayMs(10);
        mockSmsProperties.setFailRate(1.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.NON_RETRYABLE);
        mockMvc.perform(get("/admin/mock-sms/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.delayMs").value(10))
                .andExpect(jsonPath("$.data.failRate").value(1.0))
                .andExpect(jsonPath("$.data.failKind").value("NON_RETRYABLE"));

        // 修改走 Nacos 配置中心（notify-sender.yaml 的 notify.channel.mock-sms），PUT 接口已经删掉：调了返回错误，配置不会变。
        // 「失败率不能大于 1」这条校验还在，挪到了配置绑定的时候，见 DynamicConfigTest
        int status = mockMvc.perform(put("/admin/mock-sms/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delayMs\": 10, \"failRate\": 1.5, \"failKind\": \"RETRYABLE\"}"))
                .andReturn().getResponse().getStatus();

        assertTrue(status >= 400, "修改接口已经删除，应该返回错误状态码，实际是 " + status);
        assertEquals(10L, mockSmsProperties.getDelayMs(), "配置没有被改动");
        assertEquals(1.0, mockSmsProperties.getFailRate(), "配置没有被改动");
        assertEquals(MockSmsFailKind.NON_RETRYABLE, mockSmsProperties.getFailKind(), "配置没有被改动");
    }

    @Test
    void testSyncCompareEndpoint() throws Exception {
        // 同步对照接口：在请求线程里直接调渠道，什么都不写。压测时拿它和异步接口比接口延迟
        mockMvc.perform(post("/notify/send-sync")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "bizKey": "compare:1",
                                  "templateCode": "PATENT_FEE_DUE_SMS",
                                  "receivers": ["13800000099"],
                                  "params": {"patentName": "某种电池", "dueDate": "2027-01-10"}
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0));

        // 渠道确实被调用了
        assertEquals(1, mockSmsChannelHandler.sentCount("13800000099"));
        // 发送服务自己的两张表一行都没写（通知请求和 outbox 归接入服务，这个账号本来就写不了）
        assertEquals(0L, sendRecordMapper.selectCount(null).longValue());
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue());
    }

    // ====================================
    // 辅助方法
    // ====================================

    /**
     * 造一条用初始短信模板发的通知，并在「接入服务」那里登记（人工补偿、超时重发时会来取）
     */
    private OutboxPayload message(String... phones) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        OutboxPayload payload = Messages.fromTemplate(SMS_TEMPLATE, requestId, "it:" + requestId, List.of(phones),
                Map.of("patentName", "某种电池", "dueDate", "2027-01-10"));
        payloads.put(requestId, payload);
        return payload;
    }

    private SendOutboxMessageDO sendOutboxOf(String requestId) {
        SendOutboxMessageDO outbox = sendOutboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(SendOutboxMessageDO.class).eq(SendOutboxMessageDO::getRequestId, requestId));
        assertTrue(outbox != null, "找不到重新投递的消息：" + requestId);
        return outbox;
    }

    private SendRecordDO reload(SendRecordDO record) {
        return sendRecordMapper.selectById(record.getId());
    }

    private SendRecordLogDO lastLog(SendRecordDO record) {
        List<SendRecordLogDO> logs = sendRecordLogMapper.selectList(Wrappers.lambdaQuery(SendRecordLogDO.class)
                .eq(SendRecordLogDO::getRecordId, record.getId())
                .orderByDesc(SendRecordLogDO::getId));
        assertTrue(!logs.isEmpty(), "记录 " + record.getId() + " 应该有状态变更日志");
        return logs.get(0);
    }
}
