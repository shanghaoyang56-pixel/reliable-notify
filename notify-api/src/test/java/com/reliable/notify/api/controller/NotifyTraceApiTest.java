package com.reliable.notify.api.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.client.NotifySenderClient;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.api.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.SendTrace;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.client.ResourceAccessException;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 链路查询接口 + 真实 MySQL。
 *
 * 这个用例原来在发送服务的状态机集成测试里（单体时消费者和链路接口在同一个应用里，可以先消费再查）。
 * 拆分后链路接口在接入服务，发送记录和状态变更历史归发送服务，要通过服务之间的调用去拿。
 * 这里用 Mock 顶替那一次调用（发送服务不在测试进程里），验证的是接入服务把两边的数据拼对了；
 * 真的跨进程走一遍的用例在 notify-e2e 的链路测试里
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
    private ObjectMapper objectMapper;

    /**
     * 到发送服务去取链路数据的那次调用。发送服务不在测试进程里，用 Mock 顶替
     */
    @MockitoBean
    private NotifySenderClient notifySenderClient;

    @AfterEach
    void cleanUp() {
        clearTables("outbox_message", "notify_request");
    }

    @Test
    void testTrace() throws Exception {
        String requestId = insertRequest();

        // 发送服务那边的样子：一条已经发送成功的短信，和一条人工补偿时写的重新投递消息
        SendRecordTraceRespVO record = new SendRecordTraceRespVO();
        record.setId(900L);
        record.setChannel("SMS");
        record.setReceiver(PHONE);
        record.setStatus("SUCCESS");
        record.setAttempts(5);
        OutboxTraceRespVO retryOutbox = new OutboxTraceRespVO();
        retryOutbox.setId(901L);
        retryOutbox.setStatus("SENT");
        retryOutbox.setPayload("{\"requestId\":\"" + requestId + "\",\"bizKey\":\"it\",\"recordId\":900}");
        when(notifySenderClient.sendTrace(requestId)).thenReturn(
                CommonResult.success(new SendTrace(List.of(record), List.of(retryOutbox))));

        mockMvc.perform(get("/notify/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.requestId").value(requestId))
                .andExpect(jsonPath("$.data.channel").value("SMS"))
                .andExpect(jsonPath("$.data.receivers[0]").value(PHONE))
                // 接入服务自己的 outbox 消息：提交时写的那一条
                .andExpect(jsonPath("$.data.outbox.length()").value(1))
                .andExpect(jsonPath("$.data.outbox[0].status").value("SENT"))
                // 发送服务那边的：发送记录，和它自己写的延迟投递消息
                .andExpect(jsonPath("$.data.records.length()").value(1))
                .andExpect(jsonPath("$.data.records[0].status").value("SUCCESS"))
                .andExpect(jsonPath("$.data.records[0].attempts").value(5))
                .andExpect(jsonPath("$.data.sendOutbox.length()").value(1))
                .andExpect(jsonPath("$.data.sendOutbox[0].id").value(901))
                .andExpect(jsonPath("$.data.sendOutbox[0].payload").value(retryOutbox.getPayload()))
                // 两部分数据都齐，没有缺的
                .andExpect(jsonPath("$.data.missingParts.length()").value(0));

        // 是向发送服务要来的，不是自己查的（这里的账号也查不到）
        verify(notifySenderClient).sendTrace(requestId);
    }

    @Test
    void testTraceWhenSenderHasNotProcessedTheRequestYet() throws Exception {
        String requestId = insertRequest();
        // 消息还在路上，发送服务那边什么都没有
        when(notifySenderClient.sendTrace(requestId)).thenReturn(CommonResult.success(SendTrace.empty()));

        // 「还没有数据」是空列表，不是缺：和下面「发送服务不可用」的那种情况要分得开
        mockMvc.perform(get("/notify/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.requestId").value(requestId))
                .andExpect(jsonPath("$.data.outbox.length()").value(1))
                .andExpect(jsonPath("$.data.records.length()").value(0))
                .andExpect(jsonPath("$.data.sendOutbox.length()").value(0))
                .andExpect(jsonPath("$.data.missingParts.length()").value(0));
    }

    @Test
    void testSenderIsDownGivesTheApiPartAndNamesWhatIsMissing() throws Exception {
        String requestId = insertRequest();
        // 发送服务连不上（Feign 在超时或者连接被拒之后抛的就是这类异常）
        when(notifySenderClient.sendTrace(requestId))
                .thenThrow(new ResourceAccessException("I/O error on GET request for \"http://notify-sender/internal/...\": Connection refused"));

        // 不整个报错：接入服务自己的那一部分照样返回，发送服务那两部分是 null，缺了什么写在 missingParts 里
        mockMvc.perform(get("/notify/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.requestId").value(requestId))
                .andExpect(jsonPath("$.data.outbox.length()").value(1))
                .andExpect(jsonPath("$.data.records").doesNotExist())
                .andExpect(jsonPath("$.data.sendOutbox").doesNotExist())
                .andExpect(jsonPath("$.data.missingParts[0]").value(NotifyTraceRespVO.MISSING_RECORDS))
                .andExpect(jsonPath("$.data.missingParts[1]").value(NotifyTraceRespVO.MISSING_SEND_OUTBOX))
                .andExpect(jsonPath("$.data.missingParts.length()").value(2));
    }

    @Test
    void testSenderAnsweringNonsenseIsTreatedAsUnavailable() throws Exception {
        String requestId = insertRequest();
        // 连上了，但没有给出正常的数据：和连不上同样处理
        when(notifySenderClient.sendTrace(requestId)).thenReturn(CommonResult.success(null));

        mockMvc.perform(get("/notify/{requestId}/trace", requestId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.outbox.length()").value(1))
                .andExpect(jsonPath("$.data.records").doesNotExist())
                .andExpect(jsonPath("$.data.missingParts.length()").value(2));
    }

    @Test
    void testTraceOfUnknownRequest() throws Exception {
        // 请求本身在接入服务这里就不存在：直接 404，不用去问发送服务
        mockMvc.perform(get("/notify/{requestId}/trace", "not-exist"))
                .andExpect(status().isNotFound());

        verifyNoInteractions(notifySenderClient);
    }

    /**
     * 写出一条已提交的通知请求：notify_request 一行，outbox 一行（已投递）。发送服务那边的事由上面的 Mock 来演
     */
    private String insertRequest() {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(requestId);
        request.setBizKey("it:" + requestId);
        request.setTemplateCode(SMS_TEMPLATE);
        request.setChannel("SMS");
        request.setReceivers(toJson(List.of(PHONE)));
        request.setParams(toJson(Map.of("name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10")));
        notifyRequestMapper.insert(request);

        OutboxMessageDO outbox = new OutboxMessageDO();
        outbox.setRequestId(requestId);
        outbox.setTopic("notify-send-topic");
        outbox.setPayload(toJson(new OutboxPayload(requestId, request.getBizKey(), null, "SMS", SMS_TEMPLATE,
                List.of(PHONE), Map.of("name", "张三"), null)));
        outbox.setStatus("SENT");
        outbox.setNextRetryAt(LocalDateTime.now());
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
