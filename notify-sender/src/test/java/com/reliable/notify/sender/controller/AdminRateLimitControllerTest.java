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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 渠道限流的配置接口。原来在定时提醒的集成测试里（单体时所有接口在同一个应用里），
 * 限流属于发送服务，这个用例跟着挪了过来
 *
 * 配置改由 Nacos 配置中心下发之后这里只剩查询。配置怎么绑定、怎么刷新、不合法怎么办，见 DynamicConfigTest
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
    void testConfigApiReturnsWhatIsInEffect() throws Exception {
        // 默认配置：邮件每秒 50 条，短信每秒 20 条
        mockMvc.perform(get("/admin/rate-limit/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(true))
                .andExpect(jsonPath("$.data.rules.EMAIL.rate").value(50))
                .andExpect(jsonPath("$.data.rules.SMS.rate").value(20))
                .andExpect(jsonPath("$.data.rules.SMS.intervalMs").value(1000));

        // 配置变了（运行时是 Nacos 推下来的，这里直接改）。接口返回的就是当前生效的那一份：
        // 提交的是一份完整规则表，没出现在 rules 里的渠道（邮件）不再限流，所以也不出现在返回里
        rateLimitProperties.setEnabled(false);
        rateLimitProperties.setRules(Map.of(Channel.SMS, rule(5, 2000)));
        mockMvc.perform(get("/admin/rate-limit/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(false))
                .andExpect(jsonPath("$.data.rules.SMS.rate").value(5))
                .andExpect(jsonPath("$.data.rules.SMS.intervalMs").value(2000))
                .andExpect(jsonPath("$.data.rules.EMAIL").doesNotExist());
    }

    @Test
    void testConfigIsNoLongerModifiedThroughTheApi() throws Exception {
        // 修改走 Nacos 配置中心（notify-sender.yaml 的 notify.rate-limit 一节），PUT 接口已经删掉：调了返回错误，配置不会变
        int status = mockMvc.perform(put("/admin/rate-limit/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"enabled\":true,\"rules\":{\"SMS\":{\"rate\":5,\"intervalMs\":2000}}}"))
                .andReturn().getResponse().getStatus();

        assertTrue(status >= 400, "修改接口已经删除，应该返回错误状态码，实际是 " + status);
        assertEquals(20L, rateLimitProperties.getRules().get(Channel.SMS).getRate(), "短信的规则没有被改动");
        assertEquals(50L, rateLimitProperties.getRules().get(Channel.EMAIL).getRate(), "邮件的规则没有被改动");
    }

    private static RateLimitProperties.Rule rule(long rate, long intervalMs) {
        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(rate);
        rule.setIntervalMs(intervalMs);
        return rule;
    }
}
