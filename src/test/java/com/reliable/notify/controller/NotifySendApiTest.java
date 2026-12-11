package com.reliable.notify.controller;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import com.reliable.notify.IntegrationTestBase;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.service.notify.SyncSendService;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 发送接口 + 真实 MySQL 的集成测试。对应方案第 1 周的验收：重复 bizKey 被拒绝
 */
@Tag("mysql")
// 这几个用例只关心「接口 + 落库」：把转发器和 SENDING 超时检查都关掉（间隔调到 1 小时），
// NameServer 指向一个没人监听的端口
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class NotifySendApiTest extends IntegrationTestBase {

    @Resource
    private MockMvc mockMvc;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private ObjectMapper objectMapper;
    @Resource
    private ApplicationContext applicationContext;

    @AfterEach
    void cleanTables() {
        // 每个用例结束后清空业务表，用例之间互不影响（模板表是初始化数据，保留）
        notifyRequestMapper.delete(null);
        outboxMessageMapper.delete(null);
    }

    @Test
    void testSendOk() throws Exception {
        MvcResult mvcResult = postSend(body("patent-fee:1001:2026-12-10", "PATENT_FEE_DUE_EMAIL"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.requestId").isNotEmpty())
                .andReturn();

        String requestId = JsonPath.read(
                mvcResult.getResponse().getContentAsString(StandardCharsets.UTF_8), "$.data.requestId");

        // notify_request 落了一行
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getRequestId, requestId));
        assertNotNull(request);
        assertEquals("patent-fee:1001:2026-12-10", request.getBizKey());
        // 渠道是从模板带过来的
        assertEquals("EMAIL", request.getChannel());
        // receivers、params 以 JSON 落库（MySQL 会规范化和重排 JSON 的格式，所以按解析后的结果比较）
        assertJsonEquals("[\"zhangsan@example.com\", \"lisi@example.com\"]", request.getReceivers());
        assertJsonEquals("{\"name\": \"张三\", \"patentName\": \"某种电池\", \"dueDate\": \"2027-01-10\"}", request.getParams());

        // outbox 也落了一行：状态 NEW，等转发器来投递
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId));
        assertNotNull(outbox);
        assertEquals("NEW", outbox.getStatus());
        assertEquals(0, outbox.getRetryCount());
    }

    @Test
    void testSendDuplicateBizKeyRejected() throws Exception {
        postSend(body("patent-fee:1001:2026-12-10", "PATENT_FEE_DUE_EMAIL")).andExpect(status().isOk());

        // 同一个 bizKey 再提交一次：biz_key 唯一索引冲突，被拒绝
        postSend(body("patent-fee:1001:2026-12-10", "PATENT_FEE_DUE_EMAIL"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        // 两张表各只有第一次提交的那一行
        assertEquals(1L, notifyRequestMapper.selectCount(null).longValue());
        assertEquals(1L, outboxMessageMapper.selectCount(null).longValue());
    }

    @Test
    void testSendTemplateNotFound() throws Exception {
        postSend(body("patent-fee:1002:2026-12-10", "NOT_EXIST_TEMPLATE"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));

        assertEquals(0L, notifyRequestMapper.selectCount(null).longValue());
        assertEquals(0L, outboxMessageMapper.selectCount(null).longValue());
    }

    @Test
    void testSendParamInvalid() throws Exception {
        // bizKey 为空：@NotBlank 校验不通过，接口返回 400 和具体的字段错误
        postSend("""
                        {
                          "bizKey": "",
                          "templateCode": "PATENT_FEE_DUE_EMAIL",
                          "receivers": ["zhangsan@example.com"]
                        }
                        """)
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400))
                .andExpect(jsonPath("$.msg").value("bizKey 不能为空"));

        assertEquals(0L, notifyRequestMapper.selectCount(null).longValue());
    }

    @Test
    void testSyncCompareEndpointIsOffByDefault() {
        // 同步对照接口默认不加载：没有 notify.compare.sync-endpoint-enabled=true 时，这个控制器根本不是 Bean
        assertNull(applicationContext.getBeanProvider(NotifySyncSendController.class).getIfAvailable());
        assertNull(applicationContext.getBeanProvider(SyncSendService.class).getIfAvailable());
    }

    private ResultActions postSend(String json) throws Exception {
        return mockMvc.perform(post("/notify/send")
                .contentType(MediaType.APPLICATION_JSON)
                .characterEncoding("UTF-8")
                .content(json));
    }

    private static String body(String bizKey, String templateCode) {
        return """
                {
                  "bizKey": "%s",
                  "templateCode": "%s",
                  "receivers": ["zhangsan@example.com", "lisi@example.com"],
                  "params": {"name": "张三", "patentName": "某种电池", "dueDate": "2027-01-10"}
                }
                """.formatted(bizKey, templateCode);
    }

    private void assertJsonEquals(String expected, String actual) throws Exception {
        assertEquals(objectMapper.readTree(expected), objectMapper.readTree(actual));
    }
}
