package com.reliable.notify.service.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.channel.MockSmsFailKind;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.controller.vo.MockSmsConfigVO;
import com.reliable.notify.controller.vo.NotifyTraceRespVO;
import com.reliable.notify.controller.vo.NotifySendRespVO;
import com.reliable.notify.controller.vo.SendRecordTraceRespVO;
import com.reliable.notify.consumer.ResilientRocketMQConsumer;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import com.reliable.notify.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.dal.mysql.SendRecordMapper;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * compose 链路测试的公共基类：应用连的是 docker compose 起的 MySQL、Redis 和 RocketMQ，
 * 用的是和平时启动完全一样的配置，所以测的就是真实的投递链路。
 *
 * 运行方式：先 docker compose up -d，再 mvn test -Dcompose=true
 *
 * 跳过条件（@EnabledIfSystemProperty）写在每个具体的测试类上，不写在这里：
 * 基类上的条件对子类不生效，写在基类上的话，不带 -Dcompose=true 时这些用例照样会跑
 */
@Tag("compose")
// 每个测试类跑完就关掉它的应用上下文：每个上下文里都跑着转发器和消费者，留着会干扰下一个测试类
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public abstract class ComposeTestBase {

    protected static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";
    protected static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";

    /**
     * 两个初始模板都用到的变量
     */
    protected static final Map<String, Object> PARAMS = Map.of(
            "name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10");

    @Resource
    protected TestRestTemplate restTemplate;
    @Resource
    protected OutboxMessageMapper outboxMessageMapper;
    @Resource
    protected NotifyRequestMapper notifyRequestMapper;
    @Resource
    protected SendRecordMapper sendRecordMapper;
    @Resource
    protected SendRecordLogMapper sendRecordLogMapper;
    /**
     * 通知消费者的生命周期，用来确认消费者已经启动
     */
    @Resource(name = "notifyConsumerLifecycle")
    protected ResilientRocketMQConsumer notifyConsumerLifecycle;

    /**
     * 这个用例提交过的所有 requestId，用例结束时按它清理本地库，不污染开发数据
     */
    protected final List<String> requestIds = new ArrayList<>();

    @DynamicPropertySource
    static void testFriendlyProperties(DynamicPropertyRegistry registry) {
        // 提醒任务不在测试里定时触发（cron 配成 "-" 就是关闭）：免得测试恰好跑在 9 点，被一次意外的扫描干扰
        registry.add("notify.remind.cron", () -> "-");
        // 夜间屏蔽关掉：否则晚上跑测试时，所有通知都会被推迟到第二天早上，用例全部超时
        registry.add("notify.quiet-hours.enabled", () -> "false");
    }

    @BeforeEach
    void awaitConsumerStarted() throws InterruptedException {
        // 消费者在后台线程里启动。等它起来了再提交，避免消息比消费者先进 Topic
        await(() -> notifyConsumerLifecycle.isRunning(), Duration.ofSeconds(30),
                () -> "通知消费者 30 秒内没有启动成功，检查 compose 里的 RocketMQ 是否正常");
    }

    @AfterEach
    void cleanUp() {
        if (!requestIds.isEmpty()) {
            List<Long> recordIds = sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                            .in(SendRecordDO::getRequestId, requestIds))
                    .stream().map(SendRecordDO::getId).toList();
            if (!recordIds.isEmpty()) {
                sendRecordLogMapper.delete(Wrappers.lambdaQuery(SendRecordLogDO.class)
                        .in(SendRecordLogDO::getRecordId, recordIds));
            }
            sendRecordMapper.delete(Wrappers.lambdaQuery(SendRecordDO.class)
                    .in(SendRecordDO::getRequestId, requestIds));
            notifyRequestMapper.delete(Wrappers.lambdaQuery(NotifyRequestDO.class)
                    .in(NotifyRequestDO::getRequestId, requestIds));
            outboxMessageMapper.delete(Wrappers.lambdaQuery(OutboxMessageDO.class)
                    .in(OutboxMessageDO::getRequestId, requestIds));
        }
    }

    /**
     * 提交一条邮件通知，返回 requestId
     */
    protected String postSend(String bizKeyPrefix) {
        return postSend(bizKeyPrefix, EMAIL_TEMPLATE, List.of("zhangsan@example.com"), PARAMS);
    }

    /**
     * 提交通知，返回 requestId
     */
    protected String postSend(String bizKeyPrefix, String templateCode, List<String> receivers,
                              Map<String, Object> params) {
        Map<String, Object> body = new HashMap<>();
        body.put("bizKey", bizKeyPrefix + ":" + UUID.randomUUID());
        body.put("templateCode", templateCode);
        body.put("receivers", receivers);
        body.put("params", params);

        ResponseEntity<CommonResult<NotifySendRespVO>> response = restTemplate.exchange(
                "/notify/send", HttpMethod.POST, new HttpEntity<>(body),
                new ParameterizedTypeReference<CommonResult<NotifySendRespVO>>() {
                });
        assertEquals(HttpStatus.OK, response.getStatusCode(), "接口应该受理成功，实际响应：" + response.getBody());
        assertEquals(0, response.getBody().getCode(), "接口应该返回 code = 0，实际响应：" + response.getBody());

        String requestId = response.getBody().getData().getRequestId();
        requestIds.add(requestId);
        return requestId;
    }

    /**
     * 修改 mock 短信渠道的配置，立即生效
     */
    protected void setMockSmsConfig(long delayMs, double failRate, MockSmsFailKind failKind) {
        MockSmsConfigVO config = new MockSmsConfigVO();
        config.setDelayMs(delayMs);
        config.setFailRate(failRate);
        config.setFailKind(failKind);
        ResponseEntity<CommonResult<MockSmsConfigVO>> response = restTemplate.exchange(
                "/admin/mock-sms/config", HttpMethod.PUT, new HttpEntity<>(config),
                new ParameterizedTypeReference<CommonResult<MockSmsConfigVO>>() {
                });
        assertEquals(HttpStatus.OK, response.getStatusCode(), "修改 mock 短信配置失败：" + response.getBody());
    }

    /**
     * 查一条通知的全链路
     */
    protected NotifyTraceRespVO getTrace(String requestId) {
        ResponseEntity<CommonResult<NotifyTraceRespVO>> response = restTemplate.exchange(
                "/notify/{requestId}/trace", HttpMethod.GET, null,
                new ParameterizedTypeReference<CommonResult<NotifyTraceRespVO>>() {
                }, requestId);
        assertEquals(HttpStatus.OK, response.getStatusCode(), "查询链路失败：" + response.getBody());
        return response.getBody().getData();
    }

    /**
     * @return 某个接收人的发送记录；消费者还没处理到时返回 null
     */
    protected SendRecordTraceRespVO record(String requestId, String receiver) {
        return getTrace(requestId).getRecords().stream()
                .filter(record -> receiver.equals(record.getReceiver()))
                .findFirst().orElse(null);
    }

    /**
     * @return 这些请求对应的 outbox 消息里，处于指定状态的有多少条
     */
    protected long countOutbox(String status) {
        return outboxMessageMapper.selectCount(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .in(OutboxMessageDO::getRequestId, requestIds)
                .eq(OutboxMessageDO::getStatus, status)).longValue();
    }

    protected String outboxStatus(String requestId) {
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId));
        return outbox != null ? outbox.getStatus() : null;
    }

    /**
     * 等到这些请求对应的 outbox 消息全部变成 SENT
     */
    protected void awaitAllSent(Duration timeout) throws InterruptedException {
        await(() -> countOutbox("SENT") == requestIds.size(), timeout,
                () -> "超时后仍有消息没有投递出去，outbox 现状：" + describeOutbox());
    }

    /**
     * 反复检查，直到条件成立；超时就把 supplier 描述的现场信息抛出来
     */
    protected static void await(Supplier<Boolean> condition, Duration timeout, Supplier<String> failureMessage)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.get()) {
            if (System.nanoTime() > deadline) {
                fail(failureMessage.get());
            }
            Thread.sleep(200);
        }
    }

    protected static void runDockerCompose(String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of("docker", "compose"));
        command.addAll(List.of(args));
        System.out.println("[compose] $ " + String.join(" ", command));

        // 工作目录就是项目根目录，docker compose 在那里找 docker-compose.yml
        Process process;
        try {
            process = new ProcessBuilder(command).inheritIO().start();
        } catch (IOException ex) {
            // 把「系统找不到指定的文件」翻译成能照着做的一句话
            fail("找不到 docker 命令，无法执行：" + String.join(" ", command)
                    + "。请确认 docker 在当前终端的 PATH 上（Docker Desktop 装在用户目录下时，之前开着的终端要重开一个）");
            return;
        }
        assertTrue(process.waitFor(120, TimeUnit.SECONDS),
                "docker compose 超时：" + String.join(" ", command));
        assertEquals(0, process.exitValue(), "docker compose 失败：" + String.join(" ", command));
    }

    private String describeOutbox() {
        List<OutboxMessageDO> rows = outboxMessageMapper.selectList(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .in(OutboxMessageDO::getRequestId, requestIds));
        Map<String, Integer> summary = new HashMap<>();
        for (OutboxMessageDO row : rows) {
            String key = row.getStatus() + "/retry=" + row.getRetryCount();
            summary.merge(key, 1, Integer::sum);
        }
        // 形如 {NEW/retry=3=5, SENT=15}：15 条已投递，5 条还在等第 4 次重试
        return summary.toString();
    }
}
