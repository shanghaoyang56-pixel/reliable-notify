package com.reliable.notify.service.remind;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.IntegrationTestBase;
import com.reliable.notify.channel.Channel;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.dataobject.PatentFeeDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.dal.mysql.PatentFeeMapper;
import com.reliable.notify.service.notify.NotifyRequestJsonParser;
import com.reliable.notify.service.ratelimit.RateLimitProperties;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 定时提醒 + 真实 MySQL 和 Redis 的集成测试。对应方案第 3 周的验收：
 * 「启动两个实例，同时触发扫描，同一天同一条提醒只生成一个请求」
 */
@Tag("mysql")
// 转发器关掉（间隔调到 1 小时），NameServer 指向一个没人监听的端口：这里只验证「生成请求」这一步，
// 后面的投递和发送走的是和手工提交通知一样的链路，由别的用例覆盖
@SpringBootTest(properties = {
        "notify.outbox.scan-interval-ms=3600000",
        "notify.send-record.stale-check-interval-ms=3600000",
        "rocketmq.name-server=127.0.0.1:19876"
})
@AutoConfigureMockMvc
class RemindServiceTest extends IntegrationTestBase {

    private static final String EMAIL_TEMPLATE = "PATENT_FEE_DUE_EMAIL";
    private static final String SMS_TEMPLATE = "PATENT_FEE_DUE_SMS";

    /**
     * RemindServiceImpl 里分布式锁的 key
     */
    private static final String LOCK_KEY = "notify:remind:scan";

    @Resource
    private MockMvc mockMvc;
    @Resource
    private RemindServiceImpl remindService;
    @Resource
    private PatentFeeMapper patentFeeMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private NotifyRequestJsonParser requestJsonParser;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private RateLimitProperties rateLimitProperties;
    @Resource
    private ObjectMapper objectMapper;

    @BeforeEach
    @AfterEach
    void cleanBusinessData() {
        // 初始化数据里有 4 条演示用的年费记录。清掉它们，断言才能只数这个类自己插入的记录
        outboxMessageMapper.delete(null);
        notifyRequestMapper.delete(null);
        patentFeeMapper.delete(null);
    }

    // ====================================
    // 生成提醒
    // ====================================

    @Test
    void testScanCreatesOneRequestPerTemplate() throws Exception {
        LocalDate due = LocalDate.now().plusDays(7);
        long id = insertFee("ZL-IT-1", 7, "zhangsan@example.com", "13800000041", false);

        mockMvc.perform(post("/admin/remind/scan"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.skipped").value(false))
                .andExpect(jsonPath("$.data.lockAcquired").value(true))
                .andExpect(jsonPath("$.data.scanned").value(1))
                .andExpect(jsonPath("$.data.created").value(2))
                .andExpect(jsonPath("$.data.duplicated").value(0))
                .andExpect(jsonPath("$.data.failed").value(0));

        // 业务键 = 年费记录ID : 提醒节点 : 模板 : 到期日。邮件和短信各一条请求，靠模板编码区分
        List<NotifyRequestDO> requests = requestsWithBizKey(
                "patent-fee:" + id + ":ahead-7:" + SMS_TEMPLATE + ":" + due);
        assertEquals(1, requests.size(), "短信请求");
        assertEquals(SMS_TEMPLATE, requests.get(0).getTemplateCode());
        assertEquals("NEW", outboxOf(requests.get(0).getRequestId()).getStatus());

        List<NotifyRequestDO> emails = requestsWithBizKey(
                "patent-fee:" + id + ":ahead-7:" + EMAIL_TEMPLATE + ":" + due);
        assertEquals(1, emails.size(), "邮件请求");
        assertEquals(EMAIL_TEMPLATE, emails.get(0).getTemplateCode());
        assertEquals("NEW", outboxOf(emails.get(0).getRequestId()).getStatus());

        // 邮件请求发给负责人邮箱，短信请求发给负责人手机号；渠道是从模板带过来的
        assertEquals(List.of("13800000041"), requestJsonParser.receivers(requests.get(0)));
        assertEquals("SMS", requests.get(0).getChannel());
        assertEquals(List.of("zhangsan@example.com"), requestJsonParser.receivers(emails.get(0)));
        assertEquals("EMAIL", emails.get(0).getChannel());
        // 模板变量是按年费记录填好的
        assertEquals(due.toString(), requestJsonParser.params(requests.get(0)).get("dueDate"));
        assertEquals("张三", requestJsonParser.params(requests.get(0)).get("name"));
    }

    @Test
    void testSecondScanOnTheSameDayCreatesNothing() {
        insertFee("ZL-IT-2", 7, "lisi@example.com", "13800000042", false);

        RemindScanResult first = remindService.scan();
        RemindScanResult second = remindService.scan();

        assertEquals(2, first.created());
        // 第二次扫描：同一个提醒节点的业务键已经存在，被 notify_request 的唯一索引挡住
        assertEquals(0, second.created());
        assertEquals(2, second.duplicated());
        assertEquals(0, second.failed());
        assertEquals(2L, notifyRequestMapper.selectCount(null).longValue(), "同一天同一条提醒只应该生成一次");
    }

    @Test
    void testOnlyDueItemsAreRemindedAndMissedMilestoneIsCaughtUp() {
        // 只留邮箱：每条记录每个节点只生成一条请求，断言简单
        long twelve = insertFee("ZL-IT-3", 12, "a@example.com", null, false);
        long seven = insertFee("ZL-IT-4", 7, "b@example.com", null, false);
        long dueToday = insertFee("ZL-IT-5", 0, "c@example.com", null, false);
        long notYet = insertFee("ZL-IT-6", 31, "d@example.com", null, false);
        long expired = insertFee("ZL-IT-7", -1, "e@example.com", null, false);
        long paid = insertFee("ZL-IT-8", 7, "f@example.com", null, true);

        RemindScanResult result = remindService.scan();

        // 已缴费的和已经过期的不会被扫到；还没到最远节点的也不会
        assertEquals(3, result.scanned());
        assertEquals(3, result.created());

        // 还剩 12 天：离它最近的、已经到点的节点是 30 天。前几天任务没跑成的话，那一次提醒就在这里补发
        assertEquals(1, requestsWithBizKey(bizKey(twelve, 30, 12, EMAIL_TEMPLATE)).size());
        assertEquals(1, requestsWithBizKey(bizKey(seven, 7, 7, EMAIL_TEMPLATE)).size());
        // 到期当天属于「提前 1 天」那一次
        assertEquals(1, requestsWithBizKey(bizKey(dueToday, 1, 0, EMAIL_TEMPLATE)).size());
        for (long id : List.of(notYet, expired, paid)) {
            assertTrue(requestsOf(id).isEmpty(), "年费记录 " + id + " 不应该生成提醒");
        }
    }

    @Test
    void testItemWithOnlyPhoneGetsSmsOnly() {
        long id = insertFee("ZL-IT-9", 7, null, "13800000043", false);

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.created());
        List<NotifyRequestDO> requests = requestsOf(id);
        assertEquals(1, requests.size());
        assertEquals(SMS_TEMPLATE, requests.get(0).getTemplateCode());
    }

    // ====================================
    // 多实例：分布式锁 + 业务键唯一索引
    // ====================================

    @Test
    void testScanIsSkippedWhileAnotherInstanceHoldsTheLock() throws Exception {
        insertFee("ZL-IT-10", 7, "g@example.com", null, false);

        // 当前线程先拿住锁，扮演「另一个实例」。Redisson 的锁是按线程区分的，
        // 所以同一 JVM 里的另一个线程看到的，就是另一个实例持锁时的情形
        RLock lock = redissonClient.getLock(LOCK_KEY);
        lock.lock();
        try {
            Future<RemindScanResult> result = runInOtherThread(() -> remindService.scan());

            assertTrue(result.get().skipped(), "锁在别人手里时，这一轮应该跳过");
            assertEquals(0, result.get().created());
            assertEquals(0L, notifyRequestMapper.selectCount(null).longValue());
        } finally {
            lock.unlock();
        }

        // 锁释放之后，下一个实例照常扫
        assertEquals(1, remindService.scan().created());
    }

    @Test
    void testConcurrentScansGenerateEachReminderOnce() throws Exception {
        int itemcount = 5;
        for (int i = 0; i < itemcount; i++) {
            insertFee("ZL-IT-1" + i, 7, "owner" + i + "@example.com", null, false);
        }

        // 两个「实例」同时扫描。谁抢到锁不确定，但结果必须是每条提醒只生成一次
        List<RemindScanResult> results = runConcurrently(2, () -> remindService.scan());

        long ran = results.stream().filter(result -> !result.skipped()).count();
        long created = results.stream().mapToInt(RemindScanResult::created).sum();
        long duplicated = results.stream().mapToInt(RemindScanResult::duplicated).sum();
        assertTrue(ran >= 1 && ran <= 2, "抢到锁并真正扫描的实例应该是 1 或 2 个（先后拿到），实际：" + ran);
        assertEquals(itemcount, created, "两个实例加起来，新生成的提醒数应该等于提醒的总数");
        assertEquals((ran - 1) * itemcount, duplicated, "后扫的那个实例看到的应该全是重复");
        assertEquals(itemcount, notifyRequestMapper.selectCount(null).longValue());
    }

    @Test
    void testBizKeyStopsDuplicatesWhenLockIsNotEffective() throws Exception {
        int itemCount = 5;
        for (int i = 0; i < itemCount; i++) {
            insertFee("ZL-IT-2" + i, 7, "owner" + i + "@example.com", null, false);
        }

        // 模拟锁失效（实例长时间 GC 停顿、网络分区时锁可能过期）：两个实例都不经过锁、同时在扫。
        // 这时唯一能靠的就是 notify_request.biz_key 的唯一索引
        List<RemindScanResult> results = runConcurrently(2, () -> remindService.scanWithoutLock(LocalDate.now()));

        assertEquals(itemCount, results.stream().mapToInt(RemindScanResult::created).sum(), "每条提醒仍然只生成一次");
        assertEquals(itemCount, results.stream().mapToInt(RemindScanResult::duplicated).sum(),
                "另一个实例的每一次生成都被唯一索引挡住，算作重复");
        assertEquals(0, results.stream().mapToInt(RemindScanResult::failed).sum(), "被唯一索引挡住不算失败");
        assertEquals(itemCount, notifyRequestMapper.selectCount(null).longValue());
    }

    // ====================================
    // 接口：演示数据、渠道限流配置
    // ====================================

    @Test
    void testAddItemApi() throws Exception {
        MvcResult created = mockMvc.perform(post("/admin/remind/items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "patentNo": "ZL-API-1",
                                  "patentName": "一种柔性显示屏模组",
                                  "ownerName": "钱七",
                                  "ownerEmail": "qianqi@example.com",
                                  "dueDate": "2030-01-10"
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andReturn();
        long id = body(created).path("data").asLong();
        assertTrue(id > 0, "应该返回新记录的 ID");
        PatentFeeDO fee = patentFeeMapper.selectById(id);
        assertEquals("钱七", fee.getOwnerName());
        assertEquals("", fee.getOwnerPhone(), "没填的手机号存成空串");
        assertEquals(0, fee.getPaid());

        // 专利号重复：409
        mockMvc.perform(post("/admin/remind/items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "patentNo": "ZL-API-1",
                                  "patentName": "重复的专利号",
                                  "ownerName": "钱七",
                                  "ownerPhone": "13800000051",
                                  "dueDate": "2030-02-01"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        // 邮箱和手机号都没填：这条记录永远收不到提醒
        mockMvc.perform(post("/admin/remind/items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "patentNo": "ZL-API-2",
                                  "patentName": "没有负责人联系方式",
                                  "ownerName": "钱七",
                                  "dueDate": "2030-03-01"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("ownerEmail 和 ownerPhone 至少填一个，否则这条记录收不到提醒"));

        // 到期日早于今天、手机号格式不对：都是参数校验不通过
        mockMvc.perform(post("/admin/remind/items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "patentNo": "ZL-API-3",
                                  "patentName": "到期日已经过去",
                                  "ownerName": "钱七",
                                  "ownerEmail": "qianqi@example.com",
                                  "dueDate": "2020-01-01"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("dueDate 不能早于今天"));
        mockMvc.perform(post("/admin/remind/items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "patentNo": "ZL-API-4",
                                  "patentName": "手机号格式不对",
                                  "ownerName": "钱七",
                                  "ownerPhone": "12345",
                                  "dueDate": "2030-04-01"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.msg").value("ownerPhone 必须是 11 位手机号"));

        // 参数不合法的请求一行都没写进去
        assertEquals(1L, patentFeeMapper.selectCount(null).longValue());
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

        // 恢复成和 application.yml 一样的值
        Map<Channel, RateLimitProperties.Rule> rules = new EnumMap<>(Channel.class);
        rules.put(Channel.EMAIL, rule(50, 1000));
        rules.put(Channel.SMS, rule(20, 1000));
        rateLimitProperties.setEnabled(true);
        rateLimitProperties.setRules(rules);
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static RateLimitProperties.Rule rule(long rate, long intervalMs) {
        RateLimitProperties.Rule rule = new RateLimitProperties.Rule();
        rule.setRate(rate);
        rule.setIntervalMs(intervalMs);
        return rule;
    }

    /**
     * 插入一条年费记录，到期日是 daysLeft 天之后
     */
    private long insertFee(String patentNo, long daysLeft, String email, String phone, boolean paid) {
        PatentFeeDO fee = new PatentFeeDO();
        fee.setPatentNo(patentNo);
        fee.setPatentName("某种电池");
        fee.setOwnerName("张三");
        fee.setOwnerEmail(email != null ? email : "");
        fee.setOwnerPhone(phone != null ? phone : "");
        fee.setDueDate(LocalDate.now().plusDays(daysLeft));
        fee.setPaid(paid ? 1 : 0);
        patentFeeMapper.insert(fee);
        return fee.getId();
    }

    /**
     * 提醒请求的业务键：年费记录ID : 提醒节点 : 模板 : 到期日。到期日按「今天 + daysLeft 天」算
     */
    private static String bizKey(long patentFeeId, int ahead, long daysLeft, String templateCode) {
        return "patent-fee:" + patentFeeId + ":ahead-" + ahead + ":" + templateCode + ":"
                + LocalDate.now().plusDays(daysLeft);
    }

    private List<NotifyRequestDO> requestsWithBizKey(String bizKey) {
        return notifyRequestMapper.selectList(Wrappers.lambdaQuery(NotifyRequestDO.class)
                .eq(NotifyRequestDO::getBizKey, bizKey));
    }

    private List<NotifyRequestDO> requestsOf(long patentFeeId) {
        return notifyRequestMapper.selectList(Wrappers.lambdaQuery(NotifyRequestDO.class)
                .likeRight(NotifyRequestDO::getBizKey, "patent-fee:" + patentFeeId + ":"));
    }

    private OutboxMessageDO outboxOf(String requestId) {
        return outboxMessageMapper.selectOne(
                Wrappers.lambdaQuery(OutboxMessageDO.class).eq(OutboxMessageDO::getRequestId, requestId));
    }

    private JsonNode body(MvcResult mvcResult) throws Exception {
        return objectMapper.readTree(mvcResult.getResponse().getContentAsString(java.nio.charset.StandardCharsets.UTF_8));
    }

    private Future<RemindScanResult> runInOtherThread(Callable<RemindScanResult> task) {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            return executor.submit(task);
        } finally {
            executor.shutdown();
        }
    }

    /**
     * n 个线程等到同一时刻再同时开始执行 task，模拟多个实例同时触发
     */
    private static List<RemindScanResult> runConcurrently(int threadCount, Callable<RemindScanResult> task)
            throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            List<Future<RemindScanResult>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    barrier.await();
                    return task.call();
                }));
            }
            List<RemindScanResult> results = new ArrayList<>();
            for (Future<RemindScanResult> future : futures) {
                results.add(future.get());
            }
            return results;
        } finally {
            executor.shutdownNow();
        }
    }
}
