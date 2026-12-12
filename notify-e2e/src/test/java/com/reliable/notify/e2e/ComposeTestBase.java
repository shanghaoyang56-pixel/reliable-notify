package com.reliable.notify.e2e;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.common.vo.MockSmsConfigVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.test.EnvFile;
import com.reliable.notify.test.cluster.LocalCluster;
import com.reliable.notify.test.cluster.ServiceProcess;
import com.reliable.notify.test.cluster.ServiceType;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * compose 链路测试的公共基类。
 *
 * 应用连的是 docker compose 起的 MySQL、Redis、RocketMQ，用的是和平时启动完全一样的配置，所以测的就是真实的投递链路。
 * 和单体时不同的是：接入、发送、定时是三个独立的进程，由 {@link LocalCluster} 在本机另起（各自的端口、各自的数据库连接），
 * 测试只从外面调它们的接口、到 Mailpit 和数据库里对账，不碰任何服务的内部对象。
 *
 * 运行方式：先 docker compose up -d，再 mvn test -Dcompose=true
 *
 * 跳过条件（@EnabledIfSystemProperty）写在每个具体的测试类上，不写在这里：
 * 基类上的条件对子类不生效，写在基类上的话，不带 -Dcompose=true 时这些用例照样会跑
 */
@Tag("compose")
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

    /**
     * 发送服务启动完成后日志里的那一行，用来确认消费者已经启动
     */
    private static final Pattern CONSUMER_STARTED = Pattern.compile("消费者 notify_consumer_group 已启动");

    private static final ParameterizedTypeReference<CommonResult<NotifySendRespVO>> SEND_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<NotifyTraceRespVO>> TRACE_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<MockSmsConfigVO>> MOCK_SMS_CONFIG_RESPONSE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<CommonResult<Map<String, Integer>>> SMS_COUNTS_RESPONSE =
            new ParameterizedTypeReference<>() {
            };

    /**
     * 整个测试 JVM 共用的一套服务进程：接入服务和发送服务启动一次之后一直开着
     */
    protected static final LocalCluster cluster = LocalCluster.shared();

    /**
     * 直接查 compose 里那个 MySQL。用的是 root 账号，只给测试准备数据和对账用，不代表服务可以跨表
     */
    protected static final ComposeDb db = ComposeDb.connect();

    protected final int mailpitPort = EnvFile.getInt("MAILPIT_HTTP_PORT", 8025);

    /**
     * 这个用例提交过的所有 requestId，用例结束时按它清理本地库，不污染开发数据；对账也按它来
     */
    protected final List<String> requestIds = new ArrayList<>();

    /**
     * 用例类对接入服务有特殊要求（见 {@link #apiOverrides()}）时，这里存着那个进程；平时是空的，用默认的那个
     */
    private ServiceProcess specialApi;

    // ====================================
    // 用例类可以覆盖的几项
    // ====================================

    /**
     * 用例类需要接入服务带着特殊配置跑时覆盖它（例如打开某个故障注入开关）。
     * 返回非空的话，用例期间默认的接入服务会停掉，换成一个按这些配置启动的进程
     *
     * @return 配置项，key 不带前面的「--」
     */
    protected Map<String, String> apiOverrides() {
        return Map.of();
    }

    /**
     * 用例类要自己控制接入服务起不起（例如「写完库进程就崩」那一组）时覆盖成 true。
     * 返回 true 的话，用例期间没有任何默认的接入服务在跑
     */
    protected boolean stopsApi() {
        return false;
    }

    /**
     * 预热之前调用。用例对 outbox 的现状有要求时在这里检查，不满足就带着说明直接失败：
     * 不然要等到用例超时，报出来的还是一句看不出原因的「没有变成 SUCCESS」。默认什么都不检查
     */
    protected void checkPreconditions() {
    }

    // ====================================
    // 准备和收尾
    // ====================================

    @BeforeEach
    void prepareCluster() throws Exception {
        // 1. 拓扑恢复成默认的样子：上一个用例停掉的、另起的进程都收拾干净
        cluster.restoreDefault();
        specialApi = null;
        if (stopsApi()) {
            cluster.stop(ServiceType.API);
        } else if (!apiOverrides().isEmpty()) {
            cluster.stop(ServiceType.API);
            specialApi = cluster.startExtra(ServiceType.API, apiOverrides());
        }
        awaitConsumersStarted();
        checkPreconditions();
        warmUpPipeline();
        resetMockSmsCounts();
    }

    @AfterEach
    void cleanUp() throws Exception {
        try {
            db.deleteNotifications(requestIds);
        } finally {
            // 断言失败也要把拓扑恢复回去，不然会影响下一个用例类
            cluster.restoreDefault();
            specialApi = null;
        }
    }

    /**
     * 等默认的那个发送服务把消费者启动起来。它在后台线程里启动，等它起来了再提交，避免消息比消费者先进 Topic
     */
    private void awaitConsumersStarted() throws IOException, InterruptedException {
        ServiceProcess sender = cluster.require(ServiceType.SENDER);
        await(() -> logLinesOf(sender, CONSUMER_STARTED) >= 1, Duration.ofSeconds(30),
                () -> "发送服务 30 秒内没有把消费者启动起来，检查 compose 里的 RocketMQ 是否正常。日志末尾：\n"
                        + logTailOf(sender));
    }

    /**
     * 一个进程日志的末尾。读不到时返回一句说明，不在等待条件的 lambda 里抛受检异常
     */
    private static String logTailOf(ServiceProcess process) {
        try {
            return process.logTail();
        } catch (IOException ex) {
            return "（读不到日志文件 " + process.logFile() + "）";
        }
    }

    /**
     * 发一条预热消息，等它发送成功之后用例才开始。
     *
     * 用例自己会对「多久之内发送成功」限时，而服务刚启动时第一条消息明显更慢：类要现加载、JIT 还没热身。
     * 所以先用一条不计入断言的消息把整条链路走一遍，之后用例里的消息才是稳态的速度。
     * 预热还顺带兜住一种情况：服务抢在预建 Topic 的容器跑完之前启动（见 docker/rocketmq/create-topics.sh），
     * 这时消费者要多等二十多秒才开始消费。多等的是预热消息，不是用例的消息
     */
    private void warmUpPipeline() throws Exception {
        String receiver = uniqueReceiver("warmup");
        // stopsApi() 为 true 时整个用例期间没有接入服务；否则用 api()：有特殊配置的就是那个进程，没有就是默认的
        if (!stopsApi()) {
            String requestId = postSend(api(), "compose-warmup", EMAIL_TEMPLATE, List.of(receiver), PARAMS);
            awaitWarmUpSent(api(), requestId, receiver);
            // 故障注入的用例（IdempotencyComposeTest）里转发器每一轮都回滚：预热消息的 outbox 行会一直是 NEW，
            // 每一轮都被重发一遍，而且排在批量的最前面，用例自己的消息永远轮不到被投递。所以预热成功后把它标成 SENT
            if (apiOverrides().containsKey("notify.fault.after-send-before-mark")) {
                db.markOutboxSent(requestId);
            }
            return;
        }
        // 这个用例类不让默认的接入服务在跑：先用一个关掉转发器的临时进程把预热消息写进库，再用一个开着转发器的临时进程把它发出去
        String requestId;
        try (ServiceProcess writer = cluster.startExtra(ServiceType.API, Map.of("notify.outbox.enabled", "false"))) {
            requestId = postSend(writer, "compose-warmup", EMAIL_TEMPLATE, List.of(receiver), PARAMS);
        }
        try (ServiceProcess relayer = cluster.startExtra(ServiceType.API, Map.of())) {
            awaitWarmUpSent(relayer, requestId, receiver);
        }
    }

    /**
     * @param api 通过哪个接入服务进程查链路
     */
    private void awaitWarmUpSent(ServiceProcess api, String requestId, String receiver) throws InterruptedException {
        await(() -> record(api, requestId, receiver) != null
                        && "SUCCESS".equals(record(api, requestId, receiver).getStatus()),
                Duration.ofSeconds(120),
                () -> "预热用的通知 120 秒内没有发送成功，检查转发器和消费者是否正常：" + record(api, requestId, receiver));
    }

    // ====================================
    // 调服务
    // ====================================

    /**
     * 提交通知用的接入服务：有特殊配置的那个，没有就用默认的
     */
    protected ServiceProcess api() {
        return specialApi != null ? specialApi : cluster.require(ServiceType.API);
    }

    /**
     * 调一个服务进程自己的接口（不经过网关）。不管状态码是多少都不抛异常，由调用方去看响应
     */
    protected <T> ResponseEntity<CommonResult<T>> exchange(ServiceProcess service, HttpMethod method, String path,
                                                          Object body, ParameterizedTypeReference<CommonResult<T>> responseType) {
        RestClient.RequestBodySpec request = service.restClient().method(method).uri(path);
        if (body != null) {
            request = request.contentType(MediaType.APPLICATION_JSON).body(body);
        }
        return request.retrieve()
                .onStatus(status -> true, (httpRequest, httpResponse) -> {
                })
                .toEntity(responseType);
    }

    /**
     * 提交一条邮件通知，接收人每次都不一样，返回 requestId
     */
    protected String postSend(String bizKeyPrefix) {
        return postSend(api(), bizKeyPrefix, EMAIL_TEMPLATE, List.of(uniqueReceiver(bizKeyPrefix)), PARAMS);
    }

    /**
     * 提交通知，返回 requestId
     */
    protected String postSend(String bizKeyPrefix, String templateCode, List<String> receivers,
                              Map<String, Object> params) {
        return postSend(api(), bizKeyPrefix, templateCode, receivers, params);
    }

    /**
     * 通过指定的接入服务进程提交通知，返回 requestId
     */
    protected String postSend(ServiceProcess api, String bizKeyPrefix, String templateCode, List<String> receivers,
                              Map<String, Object> params) {
        Map<String, Object> body = new HashMap<>();
        body.put("bizKey", bizKeyPrefix + ":" + UUID.randomUUID());
        body.put("templateCode", templateCode);
        body.put("receivers", receivers);
        body.put("params", params);

        ResponseEntity<CommonResult<NotifySendRespVO>> response = exchange(
                api, HttpMethod.POST, "/notify/send", body, SEND_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "接口应该受理成功，实际响应：" + response.getBody());
        assertTrue(response.getBody() != null, "接口没有返回响应体");
        assertEquals(0, response.getBody().getCode(), "接口应该返回 code = 0，实际响应：" + response.getBody());

        String requestId = response.getBody().getData().getRequestId();
        requestIds.add(requestId);
        return requestId;
    }

    /**
     * 通过指定的接入服务进程提交通知，不检查响应，也不记进对账的名单。
     * 给「提交之后进程就崩了，等不到响应」的用例用，它们自己到库里去找这条请求
     */
    protected ResponseEntity<CommonResult<NotifySendRespVO>> postSendUnchecked(ServiceProcess api, Map<String, Object> body) {
        return exchange(api, HttpMethod.POST, "/notify/send", body, SEND_RESPONSE);
    }

    /**
     * 一个进程的日志里能匹配 pattern 的行数。读不到日志文件时返回 0，不在等待条件的 lambda 里抛受检异常
     */
    private static long logLinesOf(ServiceProcess process, Pattern pattern) {
        try {
            return process.countLogLines(pattern);
        } catch (IOException ex) {
            return 0;
        }
    }

    /**
     * 所有在运行的发送服务实例的日志里，能匹配 pattern 的行数总和。
     * 进程是另起的，测试没法在它的代码里插桩；它自己打的日志就是「这个进程里发生过什么」的证据
     */
    protected long countSenderLog(Pattern pattern) throws IOException {
        long count = 0;
        for (ServiceProcess sender : cluster.running(ServiceType.SENDER)) {
            count += sender.countLogLines(pattern);
        }
        return count;
    }

    /**
     * 一个全世界只用一次的收件人。Mailpit 里的邮件是累加的，接收人不重复才能数出「这个接收人收到了几封」
     */
    protected static String uniqueReceiver(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8) + "@example.com";
    }

    /**
     * 修改 mock 短信渠道的配置，立即生效。每一个在运行的发送服务实例都要改：这个配置是各实例记在各自内存里的
     */
    protected void setMockSmsConfig(long delayMs, double failRate, MockSmsFailKind failKind) {
        MockSmsConfigVO config = new MockSmsConfigVO();
        config.setDelayMs(delayMs);
        config.setFailRate(failRate);
        config.setFailKind(failKind);
        for (ServiceProcess sender : cluster.running(ServiceType.SENDER)) {
            ResponseEntity<CommonResult<MockSmsConfigVO>> response = exchange(
                    sender, HttpMethod.PUT, "/admin/mock-sms/config", config, MOCK_SMS_CONFIG_RESPONSE);
            assertEquals(200, response.getStatusCode().value(), "修改 mock 短信配置失败：" + response.getBody());
        }
    }

    /**
     * 清空 mock 短信的发送计数，每一个在运行的发送服务实例都清
     */
    protected void resetMockSmsCounts() {
        for (ServiceProcess sender : cluster.running(ServiceType.SENDER)) {
            ResponseEntity<CommonResult<Boolean>> response = exchange(sender, HttpMethod.DELETE,
                    "/admin/mock-sms/sent-counts", null, new ParameterizedTypeReference<CommonResult<Boolean>>() {
                    });
            assertEquals(200, response.getStatusCode().value(), "清空 mock 短信的发送计数失败：" + response.getBody());
        }
    }

    /**
     * 每个接收人实际收到了几条短信，把所有在运行的发送服务实例的计数加起来（计数是各实例记在各自内存里的）
     */
    protected Map<String, Integer> mockSmsCounts() {
        Map<String, Integer> total = new HashMap<>();
        for (ServiceProcess sender : cluster.running(ServiceType.SENDER)) {
            ResponseEntity<CommonResult<Map<String, Integer>>> response = exchange(
                    sender, HttpMethod.GET, "/admin/mock-sms/sent-counts", null, SMS_COUNTS_RESPONSE);
            assertEquals(200, response.getStatusCode().value(), "查询 mock 短信的发送计数失败：" + response.getBody());
            assertTrue(response.getBody() != null && response.getBody().getData() != null,
                    "查询 mock 短信的发送计数没有返回数据：" + response.getBody());
            response.getBody().getData().forEach((receiver, count) -> total.merge(receiver, count, Integer::sum));
        }
        return total;
    }

    /**
     * 查一条通知的全链路
     */
    protected NotifyTraceRespVO getTrace(String requestId) {
        return getTrace(api(), requestId);
    }

    /**
     * 通过指定的接入服务进程查一条通知的全链路
     */
    protected NotifyTraceRespVO getTrace(ServiceProcess api, String requestId) {
        ResponseEntity<CommonResult<NotifyTraceRespVO>> response = exchange(
                api, HttpMethod.GET, "/notify/" + requestId + "/trace", null, TRACE_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "查询链路失败：" + response.getBody());
        assertTrue(response.getBody() != null && response.getBody().getData() != null,
                "查询链路没有返回数据：" + response.getBody());
        return response.getBody().getData();
    }

    /**
     * @param api 查哪个接入服务进程
     * @return 某个接收人的发送记录；消费者还没处理到时返回 null
     */
    protected SendRecordTraceRespVO record(ServiceProcess api, String requestId, String receiver) {
        return getTrace(api, requestId).getRecords().stream()
                .filter(record -> receiver.equals(record.getReceiver()))
                .findFirst().orElse(null);
    }

    /**
     * @return 某个接收人的发送记录；消费者还没处理到时返回 null
     */
    protected SendRecordTraceRespVO record(String requestId, String receiver) {
        return record(api(), requestId, receiver);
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
        Map<String, Integer> smsCounts = mockSmsCounts();
        Map<String, Integer> byStatus = new HashMap<>();
        for (String requestId : requestIds) {
            NotifyTraceRespVO trace = getTrace(requestId);
            assertEquals(1, trace.getRecords().size(),
                    "通知 " + requestId + " 应该恰好有一条发送记录，链路：" + trace.getRecords());
            SendRecordTraceRespVO record = trace.getRecords().get(0);

            String status = record.getStatus();
            assertTrue(TERMINAL_STATUSES.contains(status), "记录 " + record.getId() + " 还没到终态，当前状态：" + status);
            byStatus.merge(status, 1, Integer::sum);

            // 成功的恰好收到 1 次；其他的（失败、死信、被拦下）一次都没收到
            int delivered = "EMAIL".equals(record.getChannel())
                    ? mailpitCountTo(record.getReceiver())
                    : smsCounts.getOrDefault(record.getReceiver(), 0);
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
        return requestIds.stream()
                .mapToLong(requestId -> getTrace(requestId).getOutbox().stream()
                        .filter(outbox -> status.equals(outbox.getStatus())).count())
                .sum();
    }

    protected String outboxStatus(String requestId) {
        OutboxTraceRespVO outbox = getTrace(requestId).getOutbox().isEmpty()
                ? null : getTrace(requestId).getOutbox().get(0);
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
            for (String requestId : requestIds) {
                List<SendRecordTraceRespVO> records = getTrace(requestId).getRecords();
                if (records.size() != 1 || !TERMINAL_STATUSES.contains(records.get(0).getStatus())) {
                    return false;
                }
            }
            return true;
        }, timeout, () -> "超时后仍有发送记录没到终态：" + describeRecords());
    }

    private String describeOutbox() {
        Map<String, Integer> summary = new HashMap<>();
        for (String requestId : requestIds) {
            for (OutboxTraceRespVO outbox : getTrace(requestId).getOutbox()) {
                summary.merge(outbox.getStatus() + "/retry=" + outbox.getRetryCount(), 1, Integer::sum);
            }
        }
        // 形如 {NEW/retry=3=5, SENT=15}：15 条已投递，5 条还在等第 4 次重试
        return summary.toString();
    }

    private String describeRecords() {
        Map<String, Integer> summary = new HashMap<>();
        for (String requestId : requestIds) {
            List<SendRecordTraceRespVO> records = getTrace(requestId).getRecords();
            if (records.isEmpty()) {
                summary.merge("还没有发送记录", 1, Integer::sum);
            } else {
                summary.merge(records.get(0).getStatus(), 1, Integer::sum);
            }
        }
        // 形如 {SUCCESS=15, PENDING=5}
        return summary.toString();
    }

    // ====================================
    // 工具
    // ====================================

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

    /**
     * 在仓库根目录执行 docker compose（docker-compose.yml 在那里）
     */
    protected static void runDockerCompose(String... args) throws Exception {
        ComposeEnv.runDockerCompose(args);
    }
}
