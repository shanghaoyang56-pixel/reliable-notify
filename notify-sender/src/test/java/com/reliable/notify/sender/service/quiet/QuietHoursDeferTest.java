package com.reliable.notify.sender.service.quiet;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.Messages;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.sender.service.record.SendRecordService;
import com.reliable.notify.test.IntegrationTestBase;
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
 * 夜间屏蔽 + 真实 MySQL 的集成测试：屏蔽时段里的通知被退回 PENDING，并写一条到屏蔽结束才投递的消息。
 * 用短信渠道，mock 短信处理器不需要任何外部依赖
 *
 * 拆分后被推迟的消息写进的是发送服务自己的本地消息表 send_outbox（不再是接入服务的 outbox_message），
 * 和改状态仍然在同一个本地事务里
 */
@Tag("mysql")
// 基类里把夜间屏蔽关掉了，这里显式打开
@SpringBootTest(properties = {
        "notify.quiet-hours.enabled=true",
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
    private SendOutboxMessageMapper sendOutboxMessageMapper;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;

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
        clearTables("send_record_log", "send_record", "send_outbox");
    }

    // ====================================
    // 推迟
    // ====================================

    @Test
    void testNonUrgentIsDeferredUntilQuietHoursEnd() {
        String phone = "13800000031";
        String requestId = newRequestId();
        OutboxPayload payload = Messages.sms(requestId, phone);

        // 不抛异常 = 确认消费。这条消息由延迟的重新投递消息带回来，不需要 RocketMQ 重试
        assertDoesNotThrow(() -> sendRecordService.consume(payload));

        SendRecordDO record = record(requestId, phone);
        assertEquals("PENDING", record.getStatus(), "屏蔽时段里的通知应该退回 PENDING");
        assertEquals(0, record.getAttempts(), "被推迟的记录还没有调用过渠道");
        assertEquals(1, record.getDeferCount());
        assertTrue(record.getFailReason().contains("夜间屏蔽"), record.getFailReason());

        // 退回去的同时写了一条重新投递的消息，到屏蔽结束的时间才会被转发器投递。
        // 写这条消息和改状态在同一个本地事务里（两张表都归发送服务），所以不需要分布式事务
        SendOutboxMessageDO outbox = sendOutboxOf(requestId);
        assertEquals("NEW", outbox.getStatus());
        // 投递时间只精确到秒（写表时截掉了毫秒），所以只比到秒
        assertEquals(quietHoursProperties.getEnd().truncatedTo(ChronoUnit.SECONDS),
                outbox.getNextRetryAt().toLocalTime(), "重新投递的时间应该是屏蔽结束的时间");
        assertTrue(outbox.getNextRetryAt().isAfter(LocalDateTime.now()));
        // 重新投递的消息带着这条通知的全部内容，而且只针对刚才推迟的那一条记录
        OutboxPayload redelivery = Messages.stored(outbox);
        assertEquals(record.getId(), redelivery.recordId());
        assertTrue(redelivery.isComplete(), "重新投递的消息要带上发送所需的全部数据");
        assertEquals(payload.template(), redelivery.template(), "模板内容和最初那条消息一样");
        assertEquals(List.of(phone), redelivery.receivers());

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
        // 一个紧急的短信模板，例如验证码、安全告警这一类。「紧急」是提交时放进消息体的模板快照里的
        String phone = "13800000032";
        OutboxPayload urgent = Messages.message(newRequestId(), "SMS", URGENT_SMS_TEMPLATE,
                "", "【专利平台】验证码 ${code}，5 分钟内有效。", null, true, List.of(phone), Map.of("code", "123456"));

        sendRecordService.consume(urgent);

        SendRecordDO record = record(urgent.requestId(), phone);
        assertEquals("SUCCESS", record.getStatus(), "紧急通知不应该被夜间屏蔽推迟");
        assertEquals(1, record.getAttempts());
        // 没有推迟，也就没有重新投递的消息
        assertEquals(0L, sendOutboxMessageMapper.selectCount(null).longValue());
    }

    @Test
    void testSendsImmediatelyWhenQuietHoursDisabled() {
        quietHoursProperties.setEnabled(false);
        String phone = "13800000033";
        String requestId = newRequestId();

        sendRecordService.consume(Messages.sms(requestId, phone));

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

    private static String newRequestId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private SendRecordDO record(String requestId, String receiver) {
        SendRecordDO record = sendRecordMapper.selectOne(Wrappers.lambdaQuery(SendRecordDO.class)
                .eq(SendRecordDO::getRequestId, requestId)
                .eq(SendRecordDO::getReceiver, receiver));
        assertTrue(record != null, "找不到发送记录：" + requestId + " / " + receiver);
        return record;
    }

    private SendOutboxMessageDO sendOutboxOf(String requestId) {
        SendOutboxMessageDO outbox = sendOutboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(SendOutboxMessageDO.class).eq(SendOutboxMessageDO::getRequestId, requestId));
        assertTrue(outbox != null, "找不到重新投递的消息：" + requestId);
        return outbox;
    }
}
