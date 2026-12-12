package com.reliable.notify.sender.service.quiet;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.service.record.SendRecordService;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 夜间屏蔽 + 真实 MySQL 的集成测试：屏蔽时段里的通知被退回 PENDING，并写一条到屏蔽结束才投递的 outbox 消息。
 * 用短信渠道，mock 短信处理器不需要任何外部依赖
 */
@Tag("mysql")
// 基类里把夜间屏蔽关掉了，这里显式打开
@SpringBootTest(properties = {
        "notify.quiet-hours.enabled=true",
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class QuietHoursDeferTest extends IntegrationTestBase {

    private static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";
    private static final String URGENT_SMS_TEMPLATE = "IT_URGENT_SMS";

    @Resource
    private MockMvc mockMvc;
    @Resource
    private SendRecordService sendRecordService;
    @Resource
    private QuietHoursProperties quietHoursProperties;
    @Resource
    private NotifyTemplateMapper notifyTemplateMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private ObjectMapper objectMapper;

    @BeforeEach
    void coverNow() {
        // 把屏蔽时段设成「现在的前后各 5 分钟」：无论用例几点跑，现在都在时段里。
        // 正好跨过午夜也没关系，时段本来就允许跨午夜
        LocalDateTime now = LocalDateTime.now();
        quietHoursProperties.setEnabled(true);
        quietHoursProperties.setStart(now.minusMinutes(5).toLocalTime());
        quietHoursProperties.setEnd(now.plusMinutes(5).toLocalTime());
    }

    @AfterEach
    void cleanUp() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
        notifyTemplateMapper.delete(Wrappers.lambdaQuery(NotifyTemplateDO.class)
                .eq(NotifyTemplateDO::getCode, URGENT_SMS_TEMPLATE));
    }

    // ====================================
    // 推迟
    // ====================================

    @Test
    void testNonUrgentIsDeferredUntilQuietHoursEnd() {
        String phone = "13800000031";
        String requestId = insertRequest(SMS_TEMPLATE, phone);

        // 不抛异常 = 确认消费。这条消息由延迟的 outbox 消息带回来，不需要 RocketMQ 重试
        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(requestId, "k")));

        SendRecordDO record = record(requestId, phone);
        assertEquals("PENDING", record.getStatus(), "屏蔽时段里的通知应该退回 PENDING");
        assertEquals(0, record.getAttempts(), "被推迟的记录还没有调用过渠道");
        assertEquals(1, record.getDeferCount());
        assertTrue(record.getFailReason().contains("夜间屏蔽"), record.getFailReason());

        // 退回去的同时写了一条 outbox 消息，到屏蔽结束的时间才会被转发器投递
        OutboxMessageDO outbox = outboxOf(requestId);
        assertEquals("NEW", outbox.getStatus());
        // outbox 的投递时间只精确到秒（写 outbox 时截掉了毫秒），所以只比到秒
        assertEquals(quietHoursProperties.getEnd().truncatedTo(ChronoUnit.SECONDS),
                outbox.getNextRetryAt().toLocalTime(), "重新投递的时间应该是屏蔽结束的时间");
        assertTrue(outbox.getNextRetryAt().isAfter(LocalDateTime.now()));
        assertTrue(outbox.getPayload().contains("\"recordId\":" + record.getId()));

        // 链路里能看到推迟的原因
        List<SendRecordLogDO> logs = sendRecordLogMapper.selectList(Wrappers.lambdaQuery(SendRecordLogDO.class)
                .eq(SendRecordLogDO::getRecordId, record.getId())
                .orderByAsc(SendRecordLogDO::getId));
        assertEquals(List.of("PENDING", "SENDING", "PENDING"),
                logs.stream().map(SendRecordLogDO::getToStatus).toList());
        assertTrue(logs.get(2).getDetail().contains("夜间屏蔽"), logs.get(2).getDetail());
    }

    @Test
    void testUrgentTemplateIsNotDeferred() {
        // 插一个紧急的短信模板，例如验证码、安全告警这一类
        NotifyTemplateDO urgent = new NotifyTemplateDO();
        urgent.setCode(URGENT_SMS_TEMPLATE);
        urgent.setChannel("SMS");
        urgent.setTitle("");
        urgent.setContent("【专利平台】验证码 ${code}，5 分钟内有效。");
        urgent.setUrgent(true);
        notifyTemplateMapper.insert(urgent);

        String phone = "13800000032";
        String requestId = insertRequest(URGENT_SMS_TEMPLATE, phone, Map.of("code", "123456"));

        sendRecordService.consume(new OutboxPayload(requestId, "k"));

        SendRecordDO record = record(requestId, phone);
        assertEquals("SUCCESS", record.getStatus(), "紧急通知不应该被夜间屏蔽推迟");
        assertEquals(1, record.getAttempts());
    }

    @Test
    void testSendsImmediatelyWhenQuietHoursDisabled() {
        quietHoursProperties.setEnabled(false);
        String phone = "13800000033";
        String requestId = insertRequest(SMS_TEMPLATE, phone);

        sendRecordService.consume(new OutboxPayload(requestId, "k"));

        assertEquals("SUCCESS", record(requestId, phone).getStatus());
    }

    // ====================================
    // 接口：运行时配置
    // ====================================

    @Test
    void testQuietHoursConfigApi() throws Exception {
        mockMvc.perform(get("/admin/quiet-hours/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(true));

        mockMvc.perform(put("/admin/quiet-hours/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"start\":\"21:30\",\"end\":\"07:00\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.start").value("21:30:00"))
                .andExpect(jsonPath("$.data.end").value("07:00:00"));
        // 立即生效，不用重启
        assertEquals(LocalTime.of(21, 30), quietHoursProperties.getStart());
        assertEquals(LocalTime.of(7, 0), quietHoursProperties.getEnd());

        // 开始和结束相同等于空时段，多半是写错了：返回 400
        mockMvc.perform(put("/admin/quiet-hours/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"start\":\"08:00\",\"end\":\"08:00\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("屏蔽时段的开始时间和结束时间不能相同"));

        // 缺少必填字段：返回 400
        mockMvc.perform(put("/admin/quiet-hours/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"start\":\"21:30\"}"))
                .andExpect(status().isBadRequest());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private String insertRequest(String templateCode, String phone) {
        return insertRequest(templateCode, phone, Map.of("patentName", "某种电池", "dueDate", "2027-01-10"));
    }

    private String insertRequest(String templateCode, String phone, Map<String, Object> params) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode(templateCode);
        request.setChannel("SMS");
        request.setReceivers(toJson(List.of(phone)));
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

    private OutboxMessageDO outboxOf(String requestId) {
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId));
        assertTrue(outbox != null, "找不到 outbox 消息：" + requestId);
        return outbox;
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
