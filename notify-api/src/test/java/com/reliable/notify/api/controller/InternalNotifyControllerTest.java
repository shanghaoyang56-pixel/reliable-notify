package com.reliable.notify.api.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.api.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.cleanup.RetentionCleanupWorker;
import com.reliable.notify.common.mq.OutboxPayload;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 接入服务的内部接口 + 真实 MySQL：别的服务通过它们拿发送服务和定时服务需要的数据
 */
@Tag("mysql")
// 转发器关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口：这里只调内部接口，不投递
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class InternalNotifyControllerTest extends IntegrationTestBase {

    @Resource
    private MockMvc mockMvc;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private ObjectMapper objectMapper;

    /**
     * 清理是异步的，真的跑起来要去删表。这里只验证「参数原样传给了执行者」，用 Mock 顶替它；
     * 真正删除的逻辑见 OutboxRetentionCleanupTest
     */
    @MockitoBean(name = "outboxRetentionCleanupWorker")
    private RetentionCleanupWorker cleanupWorker;

    @AfterEach
    void cleanUp() {
        clearTables("outbox_message", "notify_request");
    }

    // ====================================
    // 消息体
    // ====================================

    @Test
    void testPayloadOfARequest() throws Exception {
        String requestId = insertRequest(new OutboxPayload("x", "it:x", null, "EMAIL", "PATENT_FEE_DUE_EMAIL",
                List.of("zhangsan@example.com"), Map.of("name", "张三"),
                new OutboxPayload.Template("标题", "正文 ${name}", false, null)));

        mockMvc.perform(get("/internal/notify/requests/{requestId}/payload", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.requestId").value(requestId))
                // 返回的是当初存进 outbox 的那份消息体，业务键是消息体里的
                .andExpect(jsonPath("$.data.bizKey").value("it:x"))
                .andExpect(jsonPath("$.data.channel").value("EMAIL"))
                .andExpect(jsonPath("$.data.templateCode").value("PATENT_FEE_DUE_EMAIL"))
                .andExpect(jsonPath("$.data.receivers[0]").value("zhangsan@example.com"))
                .andExpect(jsonPath("$.data.params.name").value("张三"))
                .andExpect(jsonPath("$.data.template.title").value("标题"))
                .andExpect(jsonPath("$.data.template.content").value("正文 ${name}"))
                // 取回的是「针对全部接收人」的消息体，不带某一条记录
                .andExpect(jsonPath("$.data.recordId").doesNotExist());
    }

    @Test
    void testPayloadIsCompletedForAMessageWrittenBeforeTheSplit() throws Exception {
        // 拆分之前提交的消息体只有 requestId 和 bizKey。发送服务拿着它发不了，会来取完整的：要从通知请求和模板里补出来
        String requestId = insertRequest(new OutboxPayload("x", "it:x", null));

        mockMvc.perform(get("/internal/notify/requests/{requestId}/payload", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.channel").value("SMS"))
                .andExpect(jsonPath("$.data.templateCode").value("PATENT_FEE_DUE_SMS"))
                .andExpect(jsonPath("$.data.receivers[0]").value("13800000000"))
                .andExpect(jsonPath("$.data.params.name").value("张三"))
                // 模板的内容取的是此刻库里的（旧消息没有留下提交那一刻的快照）
                .andExpect(jsonPath("$.data.template.title").value(""))
                .andExpect(jsonPath("$.data.template.content").value("【专利平台】您好，您名下的专利${patentName}年费将于${dueDate}到期，请及时缴费。"))
                .andExpect(jsonPath("$.data.template.dedupRule").isNotEmpty());
    }

    @Test
    void testPayloadOfUnknownRequest() throws Exception {
        mockMvc.perform(get("/internal/notify/requests/{requestId}/payload", "not-exist"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));
    }

    // ====================================
    // 模板
    // ====================================

    @Test
    void testTemplatesAreReturnedInConfiguredOrderWithoutMissingOnes() throws Exception {
        mockMvc.perform(get("/internal/notify/templates").param("codes",
                        "PATENT_FEE_DUE_SMS", "NO_SUCH_TEMPLATE", "PATENT_FEE_DUE_EMAIL"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(2))
                .andExpect(jsonPath("$.data[0].code").value("PATENT_FEE_DUE_SMS"))
                .andExpect(jsonPath("$.data[0].channel").value("SMS"))
                .andExpect(jsonPath("$.data[1].code").value("PATENT_FEE_DUE_EMAIL"))
                .andExpect(jsonPath("$.data[1].channel").value("EMAIL"));
    }

    @Test
    void testTemplateDetail() throws Exception {
        mockMvc.perform(get("/internal/notify/templates/{code}", "PATENT_FEE_DUE_SMS"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.code").value("PATENT_FEE_DUE_SMS"))
                .andExpect(jsonPath("$.data.channel").value("SMS"))
                .andExpect(jsonPath("$.data.urgent").value(false))
                .andExpect(jsonPath("$.data.content").value("【专利平台】您好，您名下的专利${patentName}年费将于${dueDate}到期，请及时缴费。"));

        mockMvc.perform(get("/internal/notify/templates/{code}", "NO_SUCH_TEMPLATE"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));
    }

    // ====================================
    // 清理
    // ====================================

    @Test
    void testTriggerCleanupPassesTheParametersThrough() throws Exception {
        when(cleanupWorker.trigger(org.mockito.ArgumentMatchers.any())).thenReturn(true);

        mockMvc.perform(post("/internal/retention/cleanup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"cutoff\":\"2026-11-01T03:30:00\",\"batchSize\":500,\"maxBatches\":20,\"batchIntervalMs\":10}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").value(true));

        // 保留多久、每批多大是定时服务算好传过来的，这里原样交给执行者，不在接入服务里再配一份
        ArgumentCaptor<com.reliable.notify.common.rpc.RetentionCleanupRequest> captor =
                ArgumentCaptor.forClass(com.reliable.notify.common.rpc.RetentionCleanupRequest.class);
        verify(cleanupWorker).trigger(captor.capture());
        assertEquals(LocalDateTime.of(2026, 11, 1, 3, 30), captor.getValue().cutoff());
        assertEquals(500, captor.getValue().batchSize());
        assertEquals(20, captor.getValue().maxBatches());
        assertEquals(10L, captor.getValue().batchIntervalMs());
        assertTrue(captor.getValue().cutoff().isBefore(LocalDateTime.now()), "截止时间应该在过去");
    }

    /**
     * 写一条通知请求和它的 outbox 消息。payload 的 requestId 字段不重要，会被换成真实的请求号
     */
    private String insertRequest(OutboxPayload payload) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode("PATENT_FEE_DUE_SMS");
        request.setChannel("SMS");
        request.setReceivers("[\"13800000000\"]");
        request.setParams("{\"name\":\"张三\",\"patentName\":\"某种电池\",\"dueDate\":\"2027-01-10\"}");
        notifyRequestMapper.insert(request);

        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic("notify-send-topic");
        outbox.setStatus("SENT");
        try {
            outbox.setPayload(objectMapper.writeValueAsString(new OutboxPayload(requestId, payload.bizKey(), payload.recordId(),
                    payload.channel(), payload.templateCode(), payload.receivers(), payload.params(), payload.template())));
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
        outboxMessageMapper.insert(outbox);
        return requestId;
    }
}
