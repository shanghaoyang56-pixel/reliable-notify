package com.reliable.notify.e2e;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.MockSmsFailKind;
import com.reliable.notify.common.vo.MockSmsConfigVO;
import com.reliable.notify.common.vo.NotifySendRespVO;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.RateLimitConfigVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.test.EnvFile;
import com.reliable.notify.test.RepoRoot;
import com.reliable.notify.test.cluster.LocalCluster;
import com.reliable.notify.test.cluster.NacosServer;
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
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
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
 * 应用连的是 docker compose 起的 MySQL、Redis、RocketMQ、Nacos，用的是和平时启动完全一样的配置，所以测的就是真实的投递链路。
 * 接入、发送、定时是三个独立的进程，由 {@link LocalCluster} 在本机另起（各自的端口、各自的数据库连接），
 * 每个进程启动时都注册到 Nacos，互相之间按服务名找到对方。测试只从外面调它们的接口、到 Mailpit 和数据库里对账，不碰任何服务的内部对象
 *
 * 运行方式：先 docker compose up -d，再 mvn test -Dcompose=true
 *
 * 每个用例开始前，发送服务在 Nacos 上的配置会被恢复成 docker/nacos/config/notify-sender.yaml 里的默认值
 * （上个用例改过的限流值、mock 短信失败率不能漏给下一个用例）。所以跑 compose 用例期间不要在 Nacos 控制台里留着手工改的值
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
    private static final ParameterizedTypeReference<CommonResult<RateLimitConfigVO>> RATE_LIMIT_CONFIG_RESPONSE =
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
     * compose 里的 Nacos：服务都注册在它上面；发送服务的渠道限流、夜间屏蔽、mock 短信配置也从它读，运行时可以改
     */
    protected static final NacosServer nacos = NacosServer.get();

    /**
     * 发送服务在 Nacos 上的配置的 dataId，和服务里的 spring.config.import 一致
     */
    private static final String SENDER_CONFIG = "notify-sender.yaml";

    /**
     * 发布配置之后，Nacos 把变更推给各个实例、各个实例刷新完，最长等这么久
     */
    private static final Duration CONFIG_PROPAGATION_TIMEOUT = Duration.ofSeconds(60);

    /**
     * mock 短信渠道的默认配置，和 docker/nacos/config/notify-sender.yaml 里的一样
     */
    private static final MockSmsState DEFAULT_MOCK_SMS = new MockSmsState(50, 0.0, MockSmsFailKind.RETRYABLE);

    /**
     * 直接查 compose 里那个 MySQL。用的是 root 账号，只给测试准备数据和对账用，不代表服务可以跨表
     */
    protected static final ComposeDb db = ComposeDb.connect();

    protected final int mailpitPort = EnvFile.getInt("MAILPIT_HTTP_PORT", 8025);

    /**
     * 这个用例提交过的所有 requestId，用例结束时按它清理本地库，不污染开发数据；对账也按它来
     */
    protected final List<String> requestIds = java.util.Collections.synchronizedList(new ArrayList<>());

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
        // 0. Nacos 要在：服务之间按服务名找到对方、发送服务读配置，都靠它
        assertTrue(nacos.isReachable(), "连不上 Nacos（" + EnvFile.get("NACOS_ADDR", "127.0.0.1:8848") + "）。"
                + "compose 链路测试需要先 docker compose up -d，并且 docker-compose.yml 里要有 nacos 服务");
        // 1. 拓扑恢复成默认的样子：上一个用例停掉的、另起的进程都收拾干净
        cluster.restoreDefault();
        specialApi = null;
        if (stopsApi()) {
            cluster.stop(ServiceType.API);
        } else if (!apiOverrides().isEmpty()) {
            cluster.stop(ServiceType.API);
            specialApi = cluster.startExtra(ServiceType.API, apiOverrides());
        }
        // 2. 发送服务的配置恢复成默认值。发布之后 Nacos 把它推给各个实例，这里等每一个在运行的实例报告的都是默认值
        nacos.publishConfig(SENDER_CONFIG, defaultSenderConfig());
        awaitMockSmsConfig(DEFAULT_MOCK_SMS);
        awaitSmsRate(true, 20);
        awaitConsumersStarted();
        checkPreconditions();
        warmUpPipeline();
        resetMockSmsCounts();
    }

    @AfterEach
    void cleanUp() throws Exception {
        try {
            db.deleteNotifications(requestIds);
            // 把 Nacos 上的发送服务配置恢复成仓库里的原文件。用例里改配置的做法是读出来、改一项、再发布，发布回去的内容没有注释；
            // 这里直接发布原文件，跑完之后在控制台里看到的还是带说明的那一份
            String current = nacos.getConfig(SENDER_CONFIG);
            String defaults = defaultSenderConfig();
            if (current == null || !current.stripTrailing().equals(defaults.stripTrailing())) {
                nacos.publishConfig(SENDER_CONFIG, defaults);
            }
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
        awaitConsumerStarted(cluster.require(ServiceType.SENDER));
    }

    /**
     * 等一个发送服务进程把消费者启动起来
     */
    protected void awaitConsumerStarted(ServiceProcess sender) throws IOException, InterruptedException {
        await(() -> logLinesOf(sender, CONSUMER_STARTED) >= 1, Duration.ofSeconds(30),
                () -> "发送服务（端口 " + sender.port() + "）30 秒内没有把消费者启动起来，检查 compose 里的 RocketMQ 是否正常。日志末尾：\n"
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
     * 清空 mock 短信的发送计数，每一个在运行的发送服务实例都清。计数是各实例记在各自内存里的，所以只能逐个实例去清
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
    // 改发送服务的配置
    // ====================================

    /**
     * 修改 notify 这一节下面的内容
     */
    @FunctionalInterface
    protected interface SenderConfigChange {

        void apply(Map<String, Object> notifySection);
    }

    /**
     * 修改 mock 短信渠道的配置：在 Nacos 上发布新配置，Nacos 再推给各个实例。返回时每一个在运行的发送服务实例都已经生效。
     * 和单体时不一样：那时是逐个实例调它的 PUT 接口去改内存里的值，现在只改 Nacos 这一处
     */
    @SuppressWarnings("unchecked")
    protected void setMockSmsConfig(long delayMs, double failRate, MockSmsFailKind failKind)
            throws IOException, InterruptedException {
        Map<String, Object> mockSms = new LinkedHashMap<>();
        mockSms.put("delay-ms", delayMs);
        mockSms.put("fail-rate", failRate);
        mockSms.put("fail-kind", failKind.name());
        updateSenderConfig(notify -> {
            Map<String, Object> channel = (Map<String, Object>) notify.computeIfAbsent("channel", key -> new LinkedHashMap<String, Object>());
            channel.put("mock-sms", mockSms);
        });
        awaitMockSmsConfig(new MockSmsState(delayMs, failRate, failKind));
    }

    /**
     * 等每一个在运行的发送服务实例都报告这份 mock 短信配置。Nacos 把变更推给各个实例的时间不完全一样，要逐个确认
     */
    protected void awaitMockSmsConfig(MockSmsState expected) throws InterruptedException {
        await(() -> cluster.running(ServiceType.SENDER).stream().allMatch(sender -> expected.equals(mockSmsConfigOf(sender))),
                CONFIG_PROPAGATION_TIMEOUT,
                () -> "发布配置后 " + CONFIG_PROPAGATION_TIMEOUT.toSeconds() + " 秒内没有全部生效，期望 " + expected
                        + "，各个实例现在是：" + describeSenderConfigs());
    }

    /**
     * 修改渠道限流：总开关和短信的速率，邮件保持每秒 50 条。返回时每一个在运行的发送服务实例都已经生效
     */
    protected void setRateLimit(boolean enabled, long smsRate) throws IOException, InterruptedException {
        Map<String, Object> rules = new LinkedHashMap<>();
        rules.put("EMAIL", rateRule(50));
        rules.put("SMS", rateRule(smsRate));
        Map<String, Object> rateLimit = new LinkedHashMap<>();
        rateLimit.put("enabled", enabled);
        rateLimit.put("rules", rules);
        updateSenderConfig(notify -> notify.put("rate-limit", rateLimit));
        awaitSmsRate(enabled, smsRate);
    }

    /**
     * 等每一个在运行的发送服务实例上的限流开关和短信速率都是这两个值
     */
    protected void awaitSmsRate(boolean enabled, long smsRate) throws InterruptedException {
        await(() -> cluster.running(ServiceType.SENDER).stream().allMatch(sender -> {
            RateLimitConfigVO config = rateLimitConfigOf(sender);
            RateLimitConfigVO.RuleVO sms = config.getRules() == null ? null : config.getRules().get(Channel.SMS);
            return config.getEnabled() == enabled && sms != null && sms.getRate() == smsRate;
        }), CONFIG_PROPAGATION_TIMEOUT,
                () -> "发布配置后 " + CONFIG_PROPAGATION_TIMEOUT.toSeconds() + " 秒内没有全部生效，期望 enabled = " + enabled
                        + "、短信 " + smsRate + " 条 / 秒，各个实例现在是：" + describeSenderConfigs());
    }

    /**
     * 读出 Nacos 上发送服务当前的配置，改 notify 这一节，再整份发布回去。
     * 没改到的各项保持 Nacos 上现在的值，做法和在控制台里编辑是同一回事
     */
    @SuppressWarnings("unchecked")
    protected void updateSenderConfig(SenderConfigChange change) throws IOException, InterruptedException {
        Map<String, Object> config = currentSenderConfig();
        Map<String, Object> notify = (Map<String, Object>) config.computeIfAbsent("notify", key -> new LinkedHashMap<String, Object>());
        change.apply(notify);
        nacos.publishConfig(SENDER_CONFIG, new Yaml().dump(config));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> currentSenderConfig() throws IOException {
        String content = nacos.getConfig(SENDER_CONFIG);
        // Nacos 上还没有这份配置时（环境刚起来、灌默认配置的容器还没跑完），从仓库里的默认配置文件起步
        if (content == null || content.isBlank()) {
            content = defaultSenderConfig();
        }
        return new Yaml().load(content);
    }

    private static String defaultSenderConfig() throws IOException {
        return Files.readString(RepoRoot.path("docker/nacos/config/notify-sender.yaml"), StandardCharsets.UTF_8);
    }

    private static Map<String, Object> rateRule(long rate) {
        Map<String, Object> rule = new LinkedHashMap<>();
        rule.put("rate", rate);
        rule.put("interval-ms", 1000);
        return rule;
    }

    private MockSmsState mockSmsConfigOf(ServiceProcess sender) {
        ResponseEntity<CommonResult<MockSmsConfigVO>> response = exchange(
                sender, HttpMethod.GET, "/admin/mock-sms/config", null, MOCK_SMS_CONFIG_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "查询 mock 短信配置失败：" + response.getBody());
        return MockSmsState.of(response.getBody().getData());
    }

    private RateLimitConfigVO rateLimitConfigOf(ServiceProcess sender) {
        ResponseEntity<CommonResult<RateLimitConfigVO>> response = exchange(
                sender, HttpMethod.GET, "/admin/rate-limit/config", null, RATE_LIMIT_CONFIG_RESPONSE);
        assertEquals(200, response.getStatusCode().value(), "查询渠道限流配置失败：" + response.getBody());
        return response.getBody().getData();
    }

    /**
     * 各个发送服务实例当前报告的配置，放进断言信息里
     */
    private String describeSenderConfigs() {
        StringBuilder text = new StringBuilder();
        for (ServiceProcess sender : cluster.running(ServiceType.SENDER)) {
            text.append("\n  端口 ").append(sender.port()).append("：mock 短信 ").append(mockSmsConfigOf(sender))
                    .append("，限流 enabled = ").append(rateLimitConfigOf(sender).getEnabled())
                    .append("，短信规则 ").append(rateLimitConfigOf(sender).getRules().get(Channel.SMS));
        }
        return text.toString();
    }

    /**
     * 一份 mock 短信配置
     */
    protected record MockSmsState(long delayMs, double failRate, MockSmsFailKind failKind) {

        static MockSmsState of(MockSmsConfigVO config) {
            return new MockSmsState(config.getDelayMs(), config.getFailRate(), config.getFailKind());
        }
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
