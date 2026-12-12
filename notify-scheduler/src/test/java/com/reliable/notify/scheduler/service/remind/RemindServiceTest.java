package com.reliable.notify.scheduler.service.remind;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.RemindScanResult;
import com.reliable.notify.scheduler.dal.dataobject.PatentFeeDO;
import com.reliable.notify.scheduler.dal.mysql.PatentFeeMapper;
import com.reliable.notify.scheduler.service.internal.NotifyApiGateway;
import com.reliable.notify.test.IntegrationTestBase;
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
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.client.ResourceAccessException;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 定时提醒 + 真实 MySQL（patent_fee）和 Redis（分布式锁）的集成测试。对应方案第 3 周的验收：
 * 「启动两个实例，同时触发扫描，同一天同一条提醒只生成一个请求」
 *
 * 拆分后定时服务不再自己写 notify_request，而是调用接入服务的发送接口。接入服务不在测试进程里，
 * 由下面这个替身来演：它记下每一次提交，并且像接入服务那样按业务键去重（那边是 notify_request 的唯一索引）。
 * 所以这里验证的是定时服务这一侧的行为：扫了哪些记录、给谁发了什么、怎么数「重复」和「失败」、锁对不对。
 * 真的跨进程提交到接入服务的用例在 notify-e2e 的链路测试里
 */
@Tag("mysql")
// NameServer 指向一个没人监听的端口：这里用不到 MQ（提醒是交给接入服务去投递的）
@SpringBootTest(properties = "rocketmq.name-server=127.0.0.1:19876")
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
    private RedissonClient redissonClient;
    @Resource
    private ObjectMapper objectMapper;

    /**
     * 替身：定时服务是通过它和接入服务打交道的
     */
    @MockitoBean
    private NotifyApiGateway notifyApi;

    /**
     * 替身手里的「notify_request」：业务键 → 受理的请求。并发下 putIfAbsent 的效果等同于唯一索引
     */
    private final Map<String, NotifySendReqVO> acceptedByBizKey = new ConcurrentHashMap<>();

    @BeforeEach
    @AfterEach
    void cleanBusinessData() {
        // 初始化数据里有 4 条演示用的年费记录。清掉它们，断言才能只数这个类自己插入的记录
        clearTables("patent_fee");
    }

    @BeforeEach
    void standInForTheApiService() {
        acceptedByBizKey.clear();
        when(notifyApi.templates(anyList())).thenReturn(List.of(
                new TemplateInfo(EMAIL_TEMPLATE, "EMAIL"), new TemplateInfo(SMS_TEMPLATE, "SMS")));
        doAnswer(acceptByBizKey()).when(notifyApi).send(any());
    }

    // ====================================
    // 生成提醒
    // ====================================

    @Test
    void testScanSubmitsOneRequestPerTemplate() throws Exception {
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
        NotifySendReqVO sms = acceptedByBizKey.get("patent-fee:" + id + ":ahead-7:" + SMS_TEMPLATE + ":" + due);
        NotifySendReqVO email = acceptedByBizKey.get("patent-fee:" + id + ":ahead-7:" + EMAIL_TEMPLATE + ":" + due);
        assertEquals(2, acceptedByBizKey.size(), "邮件、短信各一条");

        // 短信请求发给负责人手机号，邮件请求发给负责人邮箱（渠道是向接入服务查模板得到的）。
        // 走哪个渠道由接入服务按模板决定，请求里只有模板编码
        assertEquals(SMS_TEMPLATE, sms.getTemplateCode());
        assertEquals(List.of("13800000041"), sms.getReceivers());
        assertEquals(EMAIL_TEMPLATE, email.getTemplateCode());
        assertEquals(List.of("zhangsan@example.com"), email.getReceivers());
        // 模板变量是按年费记录填好的
        assertEquals(due.toString(), sms.getParams().get("dueDate"));
        assertEquals("张三", sms.getParams().get("name"));
        assertEquals("某种电池", sms.getParams().get("patentName"));
    }

    @Test
    void testSecondScanOnTheSameDayCreatesNothing() {
        insertFee("ZL-IT-2", 7, "lisi@example.com", "13800000042", false);

        RemindScanResult first = remindService.scan();
        RemindScanResult second = remindService.scan();

        assertEquals(2, first.created());
        // 第二次扫描：同一个提醒节点的业务键已经存在，接入服务回答 409，算作重复
        assertEquals(0, second.created());
        assertEquals(2, second.duplicated());
        assertEquals(0, second.failed());
        assertEquals(2, acceptedByBizKey.size(), "同一天同一条提醒只应该生成一次");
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
        assertEquals(1, acceptedWithBizKey(bizKey(twelve, 30, 12, EMAIL_TEMPLATE)).size());
        assertEquals(1, acceptedWithBizKey(bizKey(seven, 7, 7, EMAIL_TEMPLATE)).size());
        // 到期当天属于「提前 1 天」那一次
        assertEquals(1, acceptedWithBizKey(bizKey(dueToday, 1, 0, EMAIL_TEMPLATE)).size());
        for (long id : List.of(notYet, expired, paid)) {
            assertTrue(acceptedOf(id).isEmpty(), "年费记录 " + id + " 不应该生成提醒");
        }
    }

    @Test
    void testItemWithOnlyPhoneGetsSmsOnly() {
        long id = insertFee("ZL-IT-9", 7, null, "13800000043", false);

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.created());
        List<NotifySendReqVO> requests = acceptedOf(id);
        assertEquals(1, requests.size());
        assertEquals(SMS_TEMPLATE, requests.get(0).getTemplateCode());
    }

    // ====================================
    // 接入服务那边出问题
    // ====================================

    @Test
    void testReminderThatTheApiDidNotAcceptIsCountedAsFailed() {
        insertFee("ZL-IT-11", 7, "h@example.com", null, false);
        // 接入服务连不上：这一次调用没有成功，接入服务那边不会有这条提醒的 notify_request。
        // 用 doThrow 而不是 when(...)：when 里会先调用一次这个方法，替身的默认回答里拿不到参数
        doThrow(new ResourceAccessException("I/O error: Connection refused")).when(notifyApi).send(any());

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.scanned());
        assertEquals(0, result.created());
        assertEquals(0, result.duplicated(), "没提交成功不能算成「重复」");
        assertEquals(1, result.failed());
        // 扫描线程没有卡住，也没有把异常抛给定时任务
        verify(notifyApi, times(1)).send(any());
    }

    @Test
    void testReminderThatFailedOnceIsCreatedByTheNextScan() {
        insertFee("ZL-IT-12", 7, "i@example.com", null, false);
        // 接入服务连不上
        doThrow(new ResourceAccessException("I/O error: Connection refused")).when(notifyApi).send(any());

        // 这一轮这条提醒没提交成功：接入服务那边不会有它的 notify_request
        assertEquals(1, remindService.scan().failed());
        assertEquals(0, acceptedByBizKey.size());

        // 下一轮接入服务恢复了（替身回到「受理 + 按业务键去重」的默认回答）。同一条年费记录还在扫描范围内
        // （它还没有对应的通知请求），这一轮把它补上
        doAnswer(acceptByBizKey()).when(notifyApi).send(any());
        RemindScanResult next = remindService.scan();

        assertEquals(1, next.created(), "漏掉的提醒要能补发");
        assertEquals(0, next.failed());
        assertEquals(1, acceptedByBizKey.size());
    }

    @Test
    void testTemplateTheApiDoesNotHaveIsSkipped() {
        insertFee("ZL-IT-13", 7, "j@example.com", "13800000052", false);
        // 配置里有两个模板，但接入服务那里只找得到邮件模板
        when(notifyApi.templates(anyList())).thenReturn(List.of(new TemplateInfo(EMAIL_TEMPLATE, "EMAIL")));

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.created(), "找不到的模板跳过，只按找得到的那个生成");
        List<NotifySendReqVO> accepted = new ArrayList<>(acceptedByBizKey.values());
        assertEquals(1, accepted.size());
        assertEquals(EMAIL_TEMPLATE, accepted.get(0).getTemplateCode());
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
            // 跳过的这一轮连接入服务都不用去问
            verifyNoInteractions(notifyApi);
        } finally {
            lock.unlock();
        }

        // 锁释放之后，下一个实例照常扫
        assertEquals(1, remindService.scan().created());
    }

    @Test
    void testConcurrentScansGenerateEachReminderOnce() throws Exception {
        int itemCount = 5;
        for (int i = 0; i < itemCount; i++) {
            insertFee("ZL-IT-1" + i, 7, "owner" + i + "@example.com", null, false);
        }

        // 两个「实例」同时扫描。谁抢到锁不确定，但结果必须是每条提醒只生成一次
        List<RemindScanResult> results = runConcurrently(2, () -> remindService.scan());

        long ran = results.stream().filter(result -> !result.skipped()).count();
        long created = results.stream().mapToInt(RemindScanResult::created).sum();
        long duplicated = results.stream().mapToInt(RemindScanResult::duplicated).sum();
        assertTrue(ran >= 1 && ran <= 2, "抢到锁并真正扫描的实例应该是 1 或 2 个（先后拿到），实际：" + ran);
        assertEquals(itemCount, created, "两个实例加起来，新生成的提醒数应该等于提醒的总数");
        assertEquals((ran - 1) * itemCount, duplicated, "后扫的那个实例看到的应该全是重复");
        assertEquals(itemCount, acceptedByBizKey.size());
    }

    @Test
    void testBizKeyStopsDuplicatesWhenLockIsNotEffective() throws Exception {
        int itemCount = 5;
        for (int i = 0; i < itemCount; i++) {
            insertFee("ZL-IT-2" + i, 7, "owner" + i + "@example.com", null, false);
        }

        // 模拟锁失效（实例长时间 GC 停顿、网络分区时锁可能过期）：两个实例都不经过锁、同时在扫。
        // 这时唯一能靠的就是接入服务那边 notify_request.biz_key 的唯一索引（替身按同样的规则去重）
        List<RemindScanResult> results = runConcurrently(2, () -> remindService.scanWithoutLock(LocalDate.now()));

        assertEquals(itemCount, results.stream().mapToInt(RemindScanResult::created).sum(), "每条提醒仍然只生成一次");
        assertEquals(itemCount, results.stream().mapToInt(RemindScanResult::duplicated).sum(),
                "另一个实例的每一次生成都被唯一索引挡住，算作重复");
        assertEquals(0, results.stream().mapToInt(RemindScanResult::failed).sum(), "被唯一索引挡住不算失败");
        assertEquals(itemCount, acceptedByBizKey.size());
    }

    // ====================================
    // 接口：演示数据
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

    // ====================================
    // 辅助方法
    // ====================================

    /**
     * 替身对「提交通知」的回答：受理并记下来；业务键已经受理过的，像接入服务一样回答 409。
     *
     * 给替身设回答一律用 doAnswer / doThrow 的写法，不用 when(mock.method(...))：
     * when 里会先调用一次这个方法，之前设的回答还在，它会直接执行（甚至是把异常抛出来）
     */
    private org.mockito.stubbing.Answer<String> acceptByBizKey() {
        return invocation -> {
            NotifySendReqVO reqVO = invocation.getArgument(0);
            if (acceptedByBizKey.putIfAbsent(reqVO.getBizKey(), reqVO) != null) {
                throw new ServiceException(ErrorCode.BIZ_KEY_DUPLICATE);
            }
            return "request-" + acceptedByBizKey.size();
        };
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

    /**
     * @return 替身受理了的、业务键正好是这个的请求（0 或 1 个）
     */
    private List<NotifySendReqVO> acceptedWithBizKey(String bizKey) {
        NotifySendReqVO reqVO = acceptedByBizKey.get(bizKey);
        return reqVO != null ? List.of(reqVO) : List.of();
    }

    /**
     * @return 替身受理了的、属于这条年费记录的全部请求
     */
    private List<NotifySendReqVO> acceptedOf(long patentFeeId) {
        List<NotifySendReqVO> result = new ArrayList<>();
        acceptedByBizKey.forEach((bizKey, reqVO) -> {
            if (bizKey.startsWith("patent-fee:" + patentFeeId + ":")) {
                result.add(reqVO);
            }
        });
        return result;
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
