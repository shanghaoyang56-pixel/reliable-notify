package com.reliable.notify.service.record;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.IntegrationTestBase;
import com.reliable.notify.channel.MockSmsChannelHandler;
import com.reliable.notify.channel.MockSmsFailKind;
import com.reliable.notify.channel.MockSmsProperties;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import com.reliable.notify.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.dal.mysql.SendRecordMapper;
import com.reliable.notify.service.outbox.OutboxPayload;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 死信、人工补偿、SENDING 超时、链路查询 + 真实 MySQL 的集成测试。
 * 这里用短信渠道，mock 短信处理器不需要任何外部依赖
 */
@Tag("mysql")
// 基类里夜间屏蔽是关着的；这里再打开同步对照接口，验证它不写库、不进队列
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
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
    private ObjectMapper objectMapper;
    @Resource
    private MockSmsChannelHandler mockSmsChannelHandler;

    @AfterEach
    void cleanUp() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
        // 把 mock 短信的配置恢复成默认值，不影响后面的用例
        mockSmsProperties.setDelayMs(50);
        mockSmsProperties.setFailRate(0.0);
        mockSmsProperties.setFailKind(MockSmsFailKind.RETRYABLE);
    }

    // ====================================
    // 死信
    // ====================================

    @Test
    void testMarkDeadOnlyTouchesRecordsNotYetFinal() {
        String requestId = insertRequest(List.of(PHONE, "13800000001", "13800000002"));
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
        String requestId = insertRequest(List.of(PHONE));
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);
        sendRecordService.markDead(new OutboxPayload(requestId, "k"));

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.status").value("PENDING"));

        // 状态从 DEAD 回到 PENDING，并且重新写了一条只针对这条记录的 outbox 消息
        SendRecordDO reloaded = reload(record);
        assertEquals("PENDING", reloaded.getStatus());
        assertEquals("", reloaded.getFailReason());
        assertTrue(lastLog(record).getDetail().contains("人工补偿"));
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .eq(OutboxMessageDO::getRequestId, requestId));
        assertEquals("NEW", outbox.getStatus());
        assertTrue(outbox.getPayload().contains("\"recordId\":" + record.getId()));

        // 补偿消息被消费：这次渠道是好的，发送成功
        sendRecordService.consume(objectMapper.readValue(outbox.getPayload(), OutboxPayload.class));
        assertEquals("SUCCESS", reload(record).getStatus());

        // 已经不是 DEAD 了，再补偿一次会被拒绝
        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));
    }

    @Test
    void testRetryRejectsRecordThatIsNotDead() throws Exception {
        String requestId = insertRequest(List.of(PHONE));
        SendRecordDO record = transitionService.createPendingRecord(requestId, "SMS", PHONE);

        mockMvc.perform(post("/admin/records/{id}/retry", record.getId()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.msg").value("只有 DEAD 状态的记录可以人工补偿，当前状态：PENDING"));
    }

    @Test
    void testRetryRecordNotFound() throws Exception {
        mockMvc.perform(post("/admin/records/{id}/retry", 99999999L))
                .andExpect(status().isNotFound());
    }

    // ====================================
    // SENDING 超时
    // ====================================

    @Test
    void testStaleSendingIsResetAndRepublished() {
        String requestId = insertRequest(List.of(PHONE, "13800000001"));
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
        // 超时的那条：重置为 PENDING，并重新写了一条 outbox 消息
        SendRecordDO reloaded = reload(stale);
        assertEquals("PENDING", reloaded.getStatus());
        assertTrue(reloaded.getFailReason().contains("疑似消费者在发送途中崩溃"));
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .eq(OutboxMessageDO::getRequestId, requestId));
        assertTrue(outbox.getPayload().contains("\"recordId\":" + stale.getId()));
        // 刚开始发送的那条不受影响
        assertEquals("SENDING", reload(fresh).getStatus());
    }

    // ====================================
    // 接口：链路查询、mock 短信配置
    // ====================================

    @Test
    void testTrace() throws Exception {
        String requestId = insertRequest(List.of(PHONE));
        sendRecordService.consume(new OutboxPayload(requestId, "patent-fee:1:2026-12-10"));

        mockMvc.perform(get("/notify/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.requestId").value(requestId))
                .andExpect(jsonPath("$.data.channel").value("SMS"))
                .andExpect(jsonPath("$.data.receivers[0]").value(PHONE))
                .andExpect(jsonPath("$.data.records.length()").value(1))
                .andExpect(jsonPath("$.data.records[0].status").value("SUCCESS"))
                .andExpect(jsonPath("$.data.records[0].attempts").value(1))
                .andExpect(jsonPath("$.data.records[0].logs.length()").value(3))
                .andExpect(jsonPath("$.data.records[0].logs[0].toStatus").value("PENDING"))
                .andExpect(jsonPath("$.data.records[0].logs[2].toStatus").value("SUCCESS"));

        mockMvc.perform(get("/notify/{requestId}/trace", "not-exist"))
                .andExpect(status().isNotFound());
    }

    @Test
    void testMockSmsConfigApi() throws Exception {
        mockMvc.perform(put("/admin/mock-sms/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delayMs\": 10, \"failRate\": 1.0, \"failKind\": \"NON_RETRYABLE\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.failRate").value(1.0))
                .andExpect(jsonPath("$.data.failKind").value("NON_RETRYABLE"));
        // 立即生效，不用重启
        assertEquals(1.0, mockSmsProperties.getFailRate());
        assertEquals(MockSmsFailKind.NON_RETRYABLE, mockSmsProperties.getFailKind());
        mockMvc.perform(get("/admin/mock-sms/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.delayMs").value(10));

        // 参数不合法：失败率不能大于 1
        mockMvc.perform(put("/admin/mock-sms/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delayMs\": 10, \"failRate\": 1.5, \"failKind\": \"RETRYABLE\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("failRate 不能大于 1"));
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
        // 三张表一行都没写
        assertEquals(0L, notifyRequestMapper.selectCount(null).longValue());
        assertEquals(0L, outboxMessageMapper.selectCount(null).longValue());
        assertEquals(0L, sendRecordMapper.selectCount(null).longValue());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private String insertRequest(List<String> receivers) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode(SMS_TEMPLATE);
        request.setChannel("SMS");
        request.setReceivers(toJson(receivers));
        request.setParams(toJson(Map.of("patentName", "某种电池", "dueDate", "2027-01-10")));
        notifyRequestMapper.insert(request);
        return requestId;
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

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
