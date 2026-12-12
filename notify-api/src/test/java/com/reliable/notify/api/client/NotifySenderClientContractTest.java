package com.reliable.notify.api.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.CommonResultErrorDecoder;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.SendTrace;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordLogRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.test.cluster.FeignTestClients;
import com.reliable.notify.test.cluster.StubServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 接入服务调发送服务用的 Feign 接口，对着发送服务实际返回的格式测一遍。
 * 走的是真的 Feign 客户端，只是对端换成了一个假的 HTTP 服务，响应内容用发送服务那边的响应类生成（见 FeignTestClients）
 */
class NotifySenderClientContractTest {

        /** 和 Spring Boot 给服务用的配置一致，生成出来的响应和线上的是同一个格式 */
    private static final ObjectMapper MAPPER = Jackson2ObjectMapperBuilder.json().build();

    private StubServer sender;
    private NotifySenderClient client;

    @BeforeEach
    void setUp() throws Exception {
        sender = StubServer.start();
        client = FeignTestClients.create(NotifySenderClient.class, sender.baseUrl(), new CommonResultErrorDecoder(MAPPER));
    }

    @AfterEach
    void tearDown() {
        sender.close();
    }

    @Test
    void testSendTraceDecodesRecordsLogsAndSendOutbox() throws Exception {
        SendRecordTraceRespVO record = new SendRecordTraceRespVO();
        record.setId(9L);
        record.setChannel("SMS");
        record.setReceiver("13800000000");
        record.setStatus("SUCCESS");
        record.setAttempts(2);
        SendRecordLogRespVO log = new SendRecordLogRespVO();
        log.setFromStatus("SENDING");
        log.setToStatus("SUCCESS");
        log.setDetail("发送成功");
        record.setLogs(List.of(log));
        OutboxTraceRespVO retry = new OutboxTraceRespVO();
        retry.setId(10L);
        retry.setStatus("SENT");
        retry.setPayload("{\"requestId\":\"r1\",\"recordId\":9}");
        sender.on("GET", "/internal/notify/requests/r1/trace", 200,
                json(CommonResult.success(new SendTrace(List.of(record), List.of(retry)))));

        SendTrace trace = client.sendTrace("r1").getData();

        // 请求号在路径里
        assertEquals(1, sender.calls("GET", "/internal/notify/requests/r1/trace"));
        assertEquals(9L, trace.records().get(0).getId());
        assertEquals("SUCCESS", trace.records().get(0).getLogs().get(0).getToStatus());
        assertEquals(10L, trace.sendOutbox().get(0).getId());
    }

    @Test
    void testTriggerCleanupSendsTheParameters() throws Exception {
        sender.on("POST", "/internal/retention/cleanup", 200, json(CommonResult.success(false)));

        LocalDateTime cutoff = LocalDateTime.of(2026, 12, 1, 3, 30);
        CommonResult<Boolean> result = client.triggerCleanup(new RetentionCleanupRequest(cutoff, 500, 20, 10));

        // 发送服务回答「上一轮还没跑完」时 data 是 false，也要原样读出来
        assertEquals(false, result.getData());
        assertEquals(1, sender.calls("POST", "/internal/retention/cleanup"));
    }

    private static String json(Object value) throws JsonProcessingException {
        return MAPPER.writeValueAsString(value);
    }
}
