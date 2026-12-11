package com.reliable.notify.service.outbox;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.NotifyApplication;
import com.reliable.notify.channel.MockSmsChannelHandler;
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
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
     * 发送记录的四个终态
     */
    private static final Set<String> TERMINAL_STATUSES = Set.of("SUCCESS", "FAILED", "DEAD", "FILTERED");

    /**
     * 两个初始模板都用到的变量
     */
    protected static final Map<String, Object> PARAMS = Map.of(
            "name", "张三", "patentName", "某种电池", "dueDate", "2027-01-10");

    @Value("${MAILPIT_HTTP_PORT:8025}")
    protected int mailpitPort;

    /**
     * 这个应用上下文有没有转发器。默认有；进程崩溃那一组把它关掉了
     */
    @Value("${notify.outbox.enabled:true}")
    private boolean relayEnabled;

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
     * 用它的发送计数来对账「没有一条记录被发送超过一次」
     */
    @Resource
    protected MockSmsChannelHandler mockSmsChannelHandler;

    /**
     * 这个用例提交过的所有 requestId，用例结束时按它清理本地库，不污染开发数据；对账也按它来
     */
    protected final List<String> requestIds = new ArrayList<>();

    @DynamicPropertySource
    static void testFriendlyProperties(DynamicPropertyRegistry registry) {
        // 提醒任务不在测试里定时触发（cron 配成 "-" 就是关闭）：免得测试恰好跑在 9 点，被一次意外的扫描干扰
        registry.add("notify.remind.cron", () -> "-");
        // 过期数据清理同理
        registry.add("notify.cleanup.cron", () -> "-");
        // 夜间屏蔽关掉：否则晚上跑测试时，所有通知都会被推迟到第二天早上，用例全部超时
        registry.add("notify.quiet-hours.enabled", () -> "false");
    }

    @BeforeEach
    void awaitConsumerStarted() throws Exception {
        // 消费者在后台线程里启动。等它起来了再提交，避免消息比消费者先进 Topic
        await(() -> notifyConsumerLifecycle.isRunning(), Duration.ofSeconds(30),
                () -> "通知消费者 30 秒内没有启动成功，检查 compose 里的 RocketMQ 是否正常");
        checkPreconditions();
        warmUpPipeline();
        mockSmsChannelHandler.resetSentCounts();
    }

    /**
     * 预热之前调用。用例对 outbox 的现状有要求时在这里检查，不满足就带着说明直接失败：
     * 不然要等到用例超时，报出来的还是一句看不出原因的「没有变成 SUCCESS」。默认什么都不检查
     */
    protected void checkPreconditions() {
    }

    /**
     * 发一条预热消息，等它发送成功之后用例才开始。
     *
     * 用例自己会对「多久之内发送成功」限时，而应用刚启动时第一条消息明显更慢：类要现加载、JIT 还没热身。
     * 所以先用一条不计入断言的消息把整条链路走一遍，之后用例里的消息才是稳态的速度。
     * 预热还顺带兜住一种情况：应用抢在预建 Topic 的容器跑完之前启动（见 docker/rocketmq/create-topics.sh），
     * 这时消费者要多等二十多秒才开始消费。多等的是预热消息，不是用例的消息
     */
    private void warmUpPipeline() throws Exception {
        String receiver = uniqueReceiver("warmup");
        String requestId = postSend("compose-warmup", EMAIL_TEMPLATE, List.of(receiver), PARAMS);
        if (!relayEnabled) {
            // 这个测试类的应用上下文关掉了转发器（进程崩溃那一组）：预热消息交给一个临时的子进程来投递
            try (ChildApp ignored = startChildApp(Map.of())) {
                awaitWarmUpSent(requestId, receiver);
            }
        } else {
            awaitWarmUpSent(requestId, receiver);
        }
        markWarmUpDelivered(requestId);
    }

    /**
     * 预热消息已经发出去了，把它的 outbox 行标成 SENT。
     *
     * 平时这些行本来就是 SENT，这里什么都不做。故障注入的用例（IdempotencyComposeTest）里转发器每一轮都回滚，
     * 这一行会一直是 NEW：每一轮都被重发一遍，而且排在批量的最前面，用例自己的消息永远轮不到被投递
     */
    private void markWarmUpDelivered(String requestId) {
        List<OutboxMessageDO> rows = outboxMessageMapper.selectList(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .eq(OutboxMessageDO::getRequestId, requestId)
                .eq(OutboxMessageDO::getStatus, "NEW"));
        for (OutboxMessageDO row : rows) {
            outboxMessageMapper.markSent(row.getId());
        }
    }

    private void awaitWarmUpSent(String requestId, String receiver) throws InterruptedException {
        await(() -> record(requestId, receiver) != null && "SUCCESS".equals(record(requestId, receiver).getStatus()),
                Duration.ofSeconds(120),
                () -> "预热用的通知 120 秒内没有发送成功，检查转发器和消费者是否正常：" + record(requestId, receiver));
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

    // ====================================
    // 提交和查询
    // ====================================

    /**
     * 提交一条邮件通知，接收人每次都不一样，返回 requestId
     */
    protected String postSend(String bizKeyPrefix) {
        return postSend(bizKeyPrefix, EMAIL_TEMPLATE, List.of(uniqueReceiver(bizKeyPrefix)), PARAMS);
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
     * 一个全世界只用一次的收件人。Mailpit 里的邮件是累加的，接收人不重复才能数出「这个接收人收到了几封」
     */
    protected static String uniqueReceiver(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8) + "@example.com";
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

    // ====================================
    // 对账
    // ====================================

    /**
     * 对账，对应方案里的那句话：每个场景跑完，发出的请求数 = SUCCESS + FAILED + DEAD + FILTERED 的记录数，
     * 而且没有一条记录被发送超过一次。
     *
     * 「被发送了几次」是这样数的：邮件到 Mailpit 里数收件人收到了几封；短信看 mock 渠道的发送计数。
     * 前提：这个用例提交的每条通知只有一个接收人
     */
    protected void assertReconciled() {
        List<SendRecordDO> records = sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                .in(SendRecordDO::getRequestId, requestIds));
        assertEquals(requestIds.size(), records.size(), "每条通知应该恰好有一条发送记录");

        Set<String> seen = new HashSet<>();
        Map<String, Integer> byStatus = new HashMap<>();
        for (SendRecordDO record : records) {
            assertTrue(seen.add(record.getRequestId()), "通知 " + record.getRequestId() + " 有不止一条发送记录");
            String status = record.getStatus();
            assertTrue(TERMINAL_STATUSES.contains(status), "记录 " + record.getId() + " 还没到终态，当前状态：" + status);
            byStatus.merge(status, 1, Integer::sum);

            // 成功的恰好收到 1 次；其他的（失败、死信、被拦下）一次都没收到
            int delivered = "EMAIL".equals(record.getChannel())
                    ? mailpitCountTo(record.getReceiver())
                    : mockSmsChannelHandler.sentCount(record.getReceiver());
            int expected = "SUCCESS".equals(status) ? 1 : 0;
            assertEquals(expected, delivered, "记录 " + record.getId() + "（" + record.getChannel() + " "
                    + record.getReceiver() + "）状态是 " + status + "，渠道实际被调用成功了 " + delivered + " 次");
        }
        System.out.println("[reconcile] 发出 " + requestIds.size() + " 条通知：" + byStatus
                + "，加起来等于发出的条数，没有一条被发送超过一次");
    }

    /**
     * 到 Mailpit 里数发给这个收件人的邮件有几封
     */
    protected int mailpitCountTo(String receiver) {
        JsonNode root = RestClient.create("http://localhost:" + mailpitPort).get()
                .uri(uriBuilder -> uriBuilder.path("/api/v1/search")
                        .queryParam("query", "to:" + receiver).build())
                .retrieve()
                .body(JsonNode.class);
        return root.path("messages_count").asInt();
    }

    // ====================================
    // outbox
    // ====================================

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
     * 等到这些请求对应的发送记录全部到了终态
     */
    protected void awaitAllTerminal(Duration timeout) throws InterruptedException {
        await(() -> {
            List<SendRecordDO> records = sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                    .in(SendRecordDO::getRequestId, requestIds));
            return records.size() == requestIds.size()
                    && records.stream().allMatch(record -> TERMINAL_STATUSES.contains(record.getStatus()));
        }, timeout, () -> "超时后仍有发送记录没到终态：" + describeRecords());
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

    // ====================================
    // 另起一个应用进程
    // ====================================

    /**
     * 用和测试相同的类路径另起一个应用进程。它和测试里的实例连同一套 MySQL、Redis、RocketMQ，
     * 端口是临时挑的一个空闲端口。
     *
     * 子进程读不到测试类用 @DynamicPropertySource 设的配置，所以下面几项要在这里单独传，和测试里的实例保持一致：
     * 夜间屏蔽关掉（否则晚上跑测试，子进程会把通知推迟到第二天早上）；
     * 定时提醒和过期数据清理关掉（测试里触发的扫描不该被定时的那次搅进来）
     *
     * @param overrides 要覆盖的配置，key 不带前面的「--」
     */
    protected static ChildApp startChildApp(Map<String, String> overrides) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        // Surefire 启动测试 JVM 时把完整的类路径放在这个属性里；拿不到就退回 java.class.path
        String classpath = System.getProperty("surefire.test.class.path");
        if (classpath == null || classpath.isBlank()) {
            classpath = System.getProperty("java.class.path");
        }
        List<String> command = new ArrayList<>(List.of(javaBin,
                "-Xmx384m", "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                "-cp", classpath, NotifyApplication.class.getName(),
                "--server.port=" + port));
        Map<String, String> properties = new HashMap<>();
        properties.put("notify.quiet-hours.enabled", "false");
        properties.put("notify.remind.cron", "-");
        properties.put("notify.cleanup.cron", "-");
        // 调用方传了同名的配置时，以调用方的为准
        properties.putAll(overrides);
        properties.forEach((key, value) -> command.add("--" + key + "=" + value));

        Path logFile = Path.of("target", "child-app-" + port + ".log");
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.redirectErrorStream(true);
        // 子进程的日志写到文件：出问题时能回头看，又不会和测试自己的日志混在一起
        builder.redirectOutput(logFile.toFile());
        ChildApp app = new ChildApp(builder.start(), port, logFile);

        await(app::isUp, Duration.ofSeconds(120), () -> "子进程 120 秒内没有启动成功。日志末尾：\n" + app.logTail());
        return app;
    }

    /**
     * 测试程序另起的一个应用进程
     */
    protected static final class ChildApp implements AutoCloseable {

        private final Process process;
        private final int port;
        private final Path logFile;
        private final RestClient restClient;

        private ChildApp(Process process, int port, Path logFile) {
            this.process = process;
            this.port = port;
            this.logFile = logFile;
            this.restClient = RestClient.create("http://127.0.0.1:" + port);
        }

        public int port() {
            return port;
        }

        /**
         * 用这个实例的接口
         */
        public RestClient restClient() {
            return restClient;
        }

        /**
         * @return 进程是否已经退出
         */
        public boolean hasExited() {
            return !process.isAlive();
        }

        /**
         * 等进程退出
         *
         * @return 退出码；超时了返回空
         */
        public Optional<Integer> awaitExit(Duration timeout) throws InterruptedException {
            return process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)
                    ? Optional.of(process.exitValue()) : Optional.empty();
        }

        /**
         * 接口能不能调通
         */
        private boolean isUp() {
            if (hasExited()) {
                fail("子进程启动过程中就退出了。日志末尾：\n" + logTail());
            }
            try {
                restClient.get().uri("/admin/rate-limit/config").retrieve().toBodilessEntity();
                return true;
            } catch (ResourceAccessException ex) {
                return false;
            }
        }

        private String logTail() {
            try {
                List<String> lines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
                return String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
            } catch (IOException ex) {
                return "（读不到日志文件 " + logFile + "）";
            }
        }

        /**
         * 关掉这个进程。正常退出等不到就强杀
         */
        @Override
        public void close() {
            process.destroy();
            try {
                if (!process.waitFor(15, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(15, TimeUnit.SECONDS);
                }
            } catch (InterruptedException ex) {
                process.destroyForcibly();
                Thread.currentThread().interrupt();
            }
        }
    }

    // ====================================
    // 现场信息
    // ====================================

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

    private String describeRecords() {
        Map<String, Integer> summary = new HashMap<>();
        for (SendRecordDO row : sendRecordMapper.selectList(Wrappers.lambdaQuery(SendRecordDO.class)
                .in(SendRecordDO::getRequestId, requestIds))) {
            summary.merge(row.getStatus(), 1, Integer::sum);
        }
        // 形如 {SUCCESS=15, PENDING=5}
        return summary.toString();
    }
}
