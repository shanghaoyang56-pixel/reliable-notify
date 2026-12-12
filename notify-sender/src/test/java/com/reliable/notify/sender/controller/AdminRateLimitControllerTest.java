package com.reliable.notify.sender.controller;

import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.service.ratelimit.RateLimitProperties;
import com.reliable.notify.test.IntegrationTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.EnumMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 渠道限流的配置接口。原来在定时提醒的集成测试里（单体时所有接口在同一个应用里），
 * 限流属于发送服务，这个用例跟着挪了过来
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里只动配置，不经过 MQ
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
@AutoConfigureMockMvc
class AdminRateLimitControllerTest extends IntegrationTestBase {

    @Resource
    private MockMvc mockMvc;
    @Resource
    private RateLimitProperties rateLimitProperties;

    @AfterEach
    void restoreDefaults() {
        // 用例中途断言失败也要恢复，不影响同一个应用上下文里的其他用例
        rateLimitProperties.setEnabled(true);
        Map<Channel, RateLimitProperties.Rule> rules = new EnumMap<>(Channel.class);
        rules.put(Channel.EMAIL, rule(50, 1000));
        rules.put(Channel.SMS, rule(20, 1000));
        rateLimitProperties.setRules(rules);
    }

    @Test
    void testRateLimitConfigApi() throws Exception {
        mockMvc.perform(get("/admin/rate-limit/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(true))
                .andExpect(jsonPath("$.data.rules.EMAIL.rate").value(50))
                .andExpect(jsonPath("$.data.rules.SMS.rate").value(20))
                .andExpect(jsonPath("$.data.rules.SMS.intervalMs").value(1000));

        // 提交的是一份完整配置：没出现在 rules 里的渠道（邮件）不再限流
        mockMvc.perform(put("/admin/rate-limit/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"rules\":{\"SMS\":{\"rate\":5,\"intervalMs\":2000}}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.rules.SMS.rate").value(5))
                .andExpect(jsonPath("$.data.rules.SMS.intervalMs").value(2000));
        assertEquals(5L, rateLimitProperties.getRules().get(Channel.SMS).getRate(), "立即生效，不用重启");
        assertEquals(2000L, rateLimitProperties.getRules().get(Channel.SMS).getIntervalMs());
        assertNull(rateLimitProperties.getRules().get(Channel.EMAIL));

        // 所有限流都关掉：压测时用来对比「限流前 / 限流后」
        mockMvc.perform(put("/admin/rate-limit/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":false,\"rules\":{}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(false));
        assertTrue(!rateLimitProperties.isEnabled());

        // 规则不合法：速率不能小于 1
        mockMvc.perform(put("/admin/rate-limit/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"rules\":{\"SMS\":{\"rate\":0,\"intervalMs\":1000}}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("rate 不能小于 1"));
    }

    private static RateLimitProperties.Rule rule(long rate, long intervalMs) {
        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(rate);
        rule.setIntervalMs(intervalMs);
        return rule;
    }
}
