package com.reliable.notify.service.remind;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.JsonNode;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.PatentFeeDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.PatentFeeMapper;
import com.reliable.notify.service.outbox.ComposeTestBase;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 完整链路上的定时提醒：扫描生成通知请求 → outbox → RocketMQ → 消费者 → 邮件发到 Mailpit
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfSystemProperty(named = "compose", matches = "true",
        disabledReason = "需要先 docker compose up -d，再用 -Dcompose=true 运行")
class RemindComposeTest extends ComposeTestBase {

    /**
     * 和 application.yml 里 notify.remind.templates 的第一个一致
     */
    private static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";

    @Value("${MAILPIT_HTTP_PORT:8025}")
    private int mailpitPort;

    @Resource
    private PatentFeeMapper patentFeeMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;

    /**
     * 这个用例插入的年费记录，用例结束时删掉
     */
    private Long patentFeeId;

    @AfterEach
    void deletePatentFee() {
        if (patentFeeId != null) {
            patentFeeMapper.deleteById(patentFeeId);
        }
    }

    @Test
    void testRemindScanDeliversEmail() throws Exception {
        // 1. 新增一条 7 天后到期的年费记录。只留邮箱：留了手机号的话，短信那一条还会受频次去重和限流的影响
        String receiver = "remind-" + UUID.randomUUID().toString().substring(0, 8) + "@example.com";
        LocalDate dueDate = LocalDate.now().plusDays(7);
        Map<String, Object> item = new HashMap<>();
        item.put("patentNo", "ZL-COMPOSE-" + UUID.randomUUID().toString().substring(0, 8));
        item.put("patentName", "某种电池及其制备方法");
        item.put("ownerName", "张三");
        item.put("ownerEmail", receiver);
        item.put("dueDate", dueDate.toString());
        ResponseEntity<CommonResult<Long>> added = restTemplate.exchange(
                "/admin/remind/items", HttpMethod.POST, new HttpEntity<>(item),
                new ParameterizedTypeReference<CommonResult<Long>>() {
                });
        assertEquals(HttpStatus.OK, added.getStatusCode(), "新增年费记录失败：" + added.getBody());
        patentFeeId = added.getBody().getData();
        assertEquals(dueDate, patentFeeMapper.selectById(patentFeeId).getDueDate());

        // 2. 扫描一次。库里其他未缴费的年费记录也会被一起处理，这是任务的正常行为；下面只断言这一条年费生成的请求
        ResponseEntity<CommonResult<RemindScanResult>> scan = scan();
        assertEquals(HttpStatus.OK, scan.getStatusCode(), "扫描失败：" + scan.getBody());
        assertTrue(!scan.getBody().getData().skipped(), "没有别的实例在扫描，这一轮不应该跳过");

        // 3. 找到为这条年费生成的邮件请求。之后的链路和手工提交通知完全一样
        String bizKey = "patent-fee:" + patentFeeId + ":ahead-7:" + EMAIL_TEMPLATE + ":" + dueDate;
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getBizKey, bizKey));
        assertTrue(request != null, "没有生成提醒请求，bizKey: " + bizKey);
        String requestId = request.getRequestId();
        requestIds.add(requestId);

        // 4. 邮件真的发到了 Mailpit，内容带着年费记录里的信息
        await(() -> record(requestId, receiver) != null && "SUCCESS".equals(record(requestId, receiver).getStatus()),
                Duration.ofSeconds(30), () -> "提醒邮件没有发出去：" + record(requestId, receiver));
        assertTrue(record(requestId, receiver).getContent().contains("某种电池及其制备方法"));
        assertTrue(record(requestId, receiver).getContent().contains("张三"));
        assertEquals(1, mailpitCountTo(receiver), "Mailpit 里收到的提醒邮件数");

        // 5. 同一天再扫一次：这个节点已经提醒过，不会再生成第二条
        RemindScanResult again = scan().getBody().getData();
        assertTrue(again.duplicated() >= 1, "第二次扫描应该把这条提醒算作重复");
        assertEquals(1L, notifyRequestMapper.selectCount(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getBizKey, bizKey)).longValue());
    }

    private ResponseEntity<CommonResult<RemindScanResult>> scan() {
        return restTemplate.exchange("/admin/remind/scan", HttpMethod.POST, new HttpEntity<>(null),
                new ParameterizedTypeReference<CommonResult<RemindScanResult>>() {
                });
    }

    /**
     * 到 Mailpit 里数发给这个收件人的邮件有几封
     */
    private int mailpitCountTo(String receiver) {
        JsonNode root = RestClient.create("http://localhost:" + mailpitPort).get()
                .uri(uriBuilder -> uriBuilder.path("/api/v1/search")
                        .queryParam("query", "to:" + receiver).build())
                .retrieve()
                .body(JsonNode.class);
        return root.path("messages_count").asInt();
    }
}
