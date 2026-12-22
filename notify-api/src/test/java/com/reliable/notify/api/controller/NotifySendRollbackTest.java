package com.reliable.notify.api.controller;

import com.reliable.notify.test.IntegrationTestBase;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 集成测试（真实 MySQL）：事务回滚时 outbox 里没有数据。对应方案第 1 周的验收
 *
 * 通过故障注入点 BEFORE_TX_COMMIT，让代码在「两张表都写完、事务提交前」抛异常
 */
@Tag("mysql")
@SpringBootTest(properties = {
        "notify.fault.before-tx-commit=true",
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class NotifySendRollbackTest extends IntegrationTestBase {

    @Resource
    private MockMvc mockMvc;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;

    @Test
    void testRollbackWhenFailureBeforeCommit() throws Exception {
        // 两张表在整个模块的测试里共用，下面数的是整张表的行数。别的用例可能留下行（比如用自己的账号写完之后删不掉），
        // 先清空，数出来的才只是这一次请求的结果。CI 上用例的执行顺序每次都可能不一样，不能指望自己排在前面
        clearTables("notify_request", "outbox_message");

        mockMvc.perform(post("/notify/send")
                        .contentType(MediaType.APPLICATION_JSON)
                        .characterEncoding("UTF-8")
                        .content("""
                                {
                                  "bizKey": "patent-fee:2001:2026-12-10",
                                  "templateCode": "PATENT_FEE_DUE_EMAIL",
                                  "receivers": ["zhangsan@example.com"]
                                }
                                """))
                .andExpect(status().isInternalServerError());

        // notify_request 那条 INSERT 已经执行过，但因为事务回滚，两张表都是 0 行。
        // 不存在「有请求、没有待投递消息」的半截数据
        assertEquals(0L, notifyRequestMapper.selectCount(null).longValue());
        assertEquals(0L, outboxMessageMapper.selectCount(null).longValue());
    }
}
