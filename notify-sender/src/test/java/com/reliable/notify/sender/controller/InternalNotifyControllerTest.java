package com.reliable.notify.sender.controller;

import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 发送服务的内部接口 + 真实 MySQL：接入服务通过它们拿发送记录、状态变更历史和延迟投递消息，定时服务通过它们触发清理
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里只调内部接口
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
@AutoConfigureMockMvc
class InternalNotifyControllerTest extends IntegrationTestBase {

    @Resource
    private MockMvc mockMvc;
    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;

    /**
     * 清理是异步的，真的跑起来要去删表。这里只验证「参数原样传给了执行者」，用 Mock 顶替它；
     * 真正删除的逻辑见 SendRetentionCleanupTest
     */
    @MockitoBean(name = "sendRetentionCleanupWorker")
    private RetentionCleanupWorker cleanupWorker;

    @AfterEach
    void cleanUp() {
        clearTables("send_record_log", "send_record", "send_outbox");
    }

    @Test
    void testTraceOfARequest() throws Exception {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        // 两个接收人，各一条记录；第一条已经成功，带着三条状态变更；还有一条被推迟时写的重新投递消息
        Long sent = insertRecord(requestId, "a@example.com", "SUCCESS");
        Long waiting = insertRecord(requestId, "b@example.com", "PENDING");
        insertLog(sent, "", "PENDING");
        insertLog(sent, "PENDING", "SENDING");
        insertLog(sent, "SENDING", "SUCCESS");
        insertLog(waiting, "", "PENDING");
        SendOutboxMessageDO retry = new SendOutboxMessageDO();
        retry.setRequestId(requestId);
        retry.setTopic("notify-send-topic");
        retry.setPayload("{\"requestId\":\"" + requestId + "\",\"bizKey\":\"k\",\"recordId\":" + waiting + "}");
        retry.setStatus("SENT");
        retry.setRetryCount(0);
        sendOutboxMessageMapper.insert(retry);

        mockMvc.perform(get("/internal/notify/requests/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                // 发送记录按 id 升序，每条带着自己的状态变更历史
                .andExpect(jsonPath("$.data.records.length()").value(2))
                .andExpect(jsonPath("$.data.records[0].id").value(sent))
                .andExpect(jsonPath("$.data.records[0].receiver").value("a@example.com"))
                .andExpect(jsonPath("$.data.records[0].status").value("SUCCESS"))
                .andExpect(jsonPath("$.data.records[0].logs.length()").value(3))
                .andExpect(jsonPath("$.data.records[0].logs[0].fromStatus").value(""))
                .andExpect(jsonPath("$.data.records[0].logs[2].toStatus").value("SUCCESS"))
                .andExpect(jsonPath("$.data.records[1].id").value(waiting))
                .andExpect(jsonPath("$.data.records[1].status").value("PENDING"))
                .andExpect(jsonPath("$.data.records[1].logs.length()").value(1))
                .andExpect(jsonPath("$.data.sendOutbox.length()").value(1))
                .andExpect(jsonPath("$.data.sendOutbox[0].id").value(retry.getId()))
                .andExpect(jsonPath("$.data.sendOutbox[0].status").value("SENT"))
                .andExpect(jsonPath("$.data.sendOutbox[0].payload").value(retry.getPayload()));
    }

    @Test
    void testTraceOfARequestTheSenderHasNotSeenYet() throws Exception {
        // 消息还在路上：发送服务这边什么都没有。两个列表都是空的，不是 404（请求本身在接入服务那里是存在的）
        mockMvc.perform(get("/internal/notify/requests/{requestId}/trace", "not-seen"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.records.length()").value(0))
                .andExpect(jsonPath("$.data.sendOutbox.length()").value(0));
    }

    @Test
    void testTriggerCleanupPassesTheParametersThrough() throws Exception {
        when(cleanupWorker.trigger(any())).thenReturn(true);

        mockMvc.perform(post("/internal/retention/cleanup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"cutoff\":\"2026-11-01T03:30:00\",\"batchSize\":500,\"maxBatches\":20,\"batchIntervalMs\":10}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").value(true));

        // 保留多久、每批多大是定时服务算好传过来的，这里原样交给执行者，不在发送服务里再配一份
        ArgumentCaptor<RetentionCleanupRequest> captor = ArgumentCaptor.forClass(RetentionCleanupRequest.class);
        verify(cleanupWorker).trigger(captor.capture());
        assertEquals(new RetentionCleanupRequest(LocalDateTime.of(2026, 11, 1, 3, 30), 500, 20, 10), captor.getValue());
    }

    private Long insertRecord(String requestId, String receiver, String status) {
        SendRecordDO record = new SendRecordDO();
        record.setRequestId(requestId);
        record.setChannel("EMAIL");
        record.setReceiver(receiver);
        record.setStatus(status);
        record.setFailReason("");
        record.setAttempts(0);
        sendRecordMapper.insert(record);
        return record.getId();
    }

    private String requestIdOfRecord(Long recordId) {
        return sendRecordMapper.selectById(recordId).getRequestId();
    }

    private void insertLog(Long recordId, String fromStatus, String toStatus) {
        SendRecordLogDO log = new SendRecordLogDO();
        log.setRecordId(recordId);
        log.setRequestId(requestIdOfRecord(recordId));
        log.setFromStatus(fromStatus);
        log.setToStatus(toStatus);
        log.setDetail("test");
        sendRecordLogMapper.insert(log);
    }
}
