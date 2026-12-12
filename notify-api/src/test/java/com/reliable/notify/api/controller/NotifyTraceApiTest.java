package com.reliable.notify.api.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 链路查询接口 + 真实 MySQL。
 *
 * 这个用例原来在发送服务的状态机集成测试里（单体时消费者和链路接口在同一个应用里，可以先消费再查）。
 * 链路接口属于接入服务，这里没有消费者，所以直接往表里写出发送服务处理完之后应有的样子，再查
 */
@Tag("mysql")
// 转发器关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口：这里只查，不投递
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class NotifyTraceApiTest extends IntegrationTestBase {

    private static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";
    private static final String PHONE = "13800000000";

    @Resource
    private MockMvc mockMvc;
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

    @AfterEach
    void cleanUp() {
        sendRecordLogMapper.delete(null);
        sendRecordMapper.delete(null);
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
    }

    @Test
    void testTrace() throws Exception {
        String requestId = insertRequest(List.of(PHONE));
        insertSentRecord(requestId, PHONE);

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

    /**
     * 写出「这条短信已经发送成功」在库里留下的样子：一条 SUCCESS 的发送记录，和三条状态变更
     */
    private void insertSentRecord(String requestId, String receiver) {
        SendRecordDO record = new SendRecordDO();
        record.setRequestId(requestId);
        record.setChannel("SMS");
        record.setReceiver(receiver);
        record.setStatus("SUCCESS");
        record.setFailReason("");
        record.setAttempts(1);
        sendRecordMapper.insert(record);

        insertLog(record.getId(), requestId, "", "PENDING", "第一次处理这条消息，创建发送记录");
        insertLog(record.getId(), requestId, "PENDING", "SENDING", "抢占成功，准备第 1 次调用渠道");
        insertLog(record.getId(), requestId, "SENDING", "SUCCESS", "发送成功");
    }

    private void insertLog(Long recordId, String requestId, String fromStatus, String toStatus, String detail) {
        SendRecordLogDO sendRecordLog = new SendRecordLogDO();
        sendRecordLog.setRecordId(recordId);
        sendRecordLog.setRequestId(requestId);
        sendRecordLog.setFromStatus(fromStatus);
        sendRecordLog.setToStatus(toStatus);
        sendRecordLog.setDetail(detail);
        sendRecordLogMapper.insert(sendRecordLog);
    }

    private String insertRequest(List<String> receivers) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode(SMS_TEMPLATE);
        request.setChannel("SMS");
        request.setReceivers(toJson(receivers));
        request.setParams(toJson(Map.of("name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10")));
        notifyRequestMapper.insert(request);

        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic("notify-send-topic");
        outbox.setPayload("{\"requestId\":\"" + requestId + "\"}");
        outbox.setStatus("SENT");
        outboxMessageMapper.insert(outbox);
        return requestId;
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }
}
