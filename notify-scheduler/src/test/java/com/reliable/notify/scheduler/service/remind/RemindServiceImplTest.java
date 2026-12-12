package com.reliable.notify.scheduler.service.remind;

import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.vo.PatentFeeCreateReqVO;
import com.reliable.notify.scheduler.dal.dataobject.PatentFeeDO;
import com.reliable.notify.scheduler.dal.mysql.PatentFeeMapper;
import com.reliable.notify.scheduler.service.internal.NotifyApiGateway;
import com.reliable.notify.scheduler.service.internal.UpstreamCircuitOpenException;
import com.reliable.notify.scheduler.service.internal.UpstreamUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.ResourceAccessException;

import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import com.reliable.notify.common.rpc.TemplateInfo;
import com.reliable.notify.common.vo.RemindScanResult;

/**
 * 提醒扫描的单元测试：年费记录的 Mapper、和接入服务打交道的那一层（NotifyApiGateway）、Redisson 全部 Mock。
 * 验证的是「哪条记录用哪个提醒节点」「biz_key 怎么拼」「锁的三种结果分别怎么处理」「重复怎么计数」这些判断。
 * 锁在真实 Redis 上的表现见 RemindServiceTest；接入服务那边的唯一索引、提交之后的全链路见 notify-e2e 的链路测试
 */
@ExtendWith(MockitoExtension.class)
class RemindServiceImplTest {

    private static final LocalDate TODAY = LocalDate.of(2026, 12, 10);

    @Mock
    private PatentFeeMapper patentFeeMapper;
    @Mock
    private NotifyApiGateway notifyApi;
    @Mock
    private RedissonClient redissonClient;
    @Mock
    private RLock lock;

    @InjectMocks
    private RemindServiceImpl remindService;

    @BeforeEach
    void setUp() throws Exception {
        // 默认配置：提前 1、7、30 天，邮件和短信两个模板
        ReflectionTestUtils.setField(remindService, "properties", new RemindProperties());
        ReflectionTestUtils.setField(remindService, "clock",
                Clock.fixed(TODAY.atStartOfDay(ZoneId.of("Asia/Shanghai")).toInstant(), ZoneId.of("Asia/Shanghai")));
        // 表里没有数据（扫一轮就结束）、锁一抢就到、模板都在。用不到这些桩的用例不算「多余的桩」
        lenient().when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt())).thenReturn(List.of());
        lenient().when(redissonClient.getLock("notify:remind:scan")).thenReturn(lock);
        lenient().when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        // 抢到锁之后，释放前会先确认「锁还 held 在当前线程手里」
        lenient().when(lock.isHeldByCurrentThread()).thenReturn(true);
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL"), template("SMS")));
    }

    // ====================================
    // 分布式锁
    // ====================================

    @Test
    public void testScanSkippedWhenAnotherInstanceHoldsTheLock() throws Exception {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(false);

        RemindScanResult result = remindService.scan();

        assertTrue(result.skipped());
        assertEquals(0, result.scanned());
        // 锁不在自己手里：既不扫描，也不释放（释放别人的锁会报错）
        verifyNoInteractions(patentFeeMapper, notifyApi);
        verify(lock, never()).unlock();
    }

    @Test
    public void testScanReleasesLockWhenDone() throws Exception {
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7)), List.of());

        RemindScanResult result = remindService.scan();

        assertTrue(result.lockAcquired());
        assertFalseSkipped(result);
        verify(lock).unlock();
    }

    @Test
    public void testScanStillRunsWhenRedisUnavailable() throws Exception {
        // Redis 连不上：不加锁照常扫。不然 Redis 一直不恢复，提醒就一直发不出去，过了到期日就永远漏掉
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenThrow(new RedisException("Unable to connect to Redis server"));
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7)), List.of());

        RemindScanResult result = remindService.scan();

        assertFalseSkipped(result);
        assertEquals(2, result.created(), "没拿到锁也应该把提醒生成出来");
        // 没有锁可释放
        verify(lock, never()).unlock();
    }

    // ====================================
    // 提醒节点和业务键
    // ====================================

    @Test
    public void testScanCreatesOneRequestPerTemplate() throws Exception {
        // 一条还剩 7 天到期的年费记录：邮件模板发给负责人邮箱，短信模板发给负责人手机号
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7)), List.of());

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.scanned());
        assertEquals(2, result.created());
        assertEquals(0, result.duplicated());
        ArgumentCaptor<NotifySendReqVO> captor = ArgumentCaptor.forClass(NotifySendReqVO.class);
        verify(notifyApi, times(2)).send(captor.capture());
        NotifySendReqVO email = captor.getAllValues().get(0);
        // 邮件和短信是两个独立的请求：业务键里用模板编码区分开
        assertEquals("patent-fee:1:ahead-7:PATENT_FEE_DUE_EMAIL:2026-12-17", email.getBizKey());
        assertEquals("PATENT_FEE_DUE_EMAIL", email.getTemplateCode());
        assertEquals(List.of("owner@example.com"), email.getReceivers());
        assertEquals("张三", email.getParams().get("name"));
        assertEquals("某种电池", email.getParams().get("patentName"));
        assertEquals("2026-12-17", email.getParams().get("dueDate"));
        NotifySendReqVO sms = captor.getAllValues().get(1);
        assertEquals("patent-fee:1:ahead-7:PATENT_FEE_DUE_SMS:2026-12-17", sms.getBizKey());
        assertEquals("PATENT_FEE_DUE_SMS", sms.getTemplateCode());
        assertEquals(List.of("13800000001"), sms.getReceivers());
    }

    @ParameterizedTest
    @CsvSource({
            // 剩余天数, 期望的提醒节点
            "30, 30",     // 正好到 30 天这个节点
            "12, 30",     // 12 天前没有别的节点，仍然属于「30 天」那一次：已经提醒过的话会被唯一索引挡住
            "7, 7",       // 7 天这个节点
            "3, 7",       // 只剩 3 天、而且 7 天那个节点还没提醒过（比如前几天任务没跑成）：补发 7 天那一次
            "1, 1",
            "0, 1"        // 到期当天：属于「提前 1 天」那一次，通常已经发过了
    })
    public void testScanPicksNearestMilestone(long daysLeft, int expectedAhead) throws Exception {
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, daysLeft)), List.of());
        // 只配邮件模板，一个节点对应一条请求，断言简单
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));

        remindService.scan();

        ArgumentCaptor<NotifySendReqVO> captor = ArgumentCaptor.forClass(NotifySendReqVO.class);
        verify(notifyApi).send(captor.capture());
        assertEquals("patent-fee:1:ahead-" + expectedAhead + ":PATENT_FEE_DUE_EMAIL:" + TODAY.plusDays(daysLeft),
                captor.getValue().getBizKey());
    }

    @Test
    public void testScanScansInBatchesByCursorPosition() throws Exception {
        // 游标分页：第二次取数的游标是上一批最后一条的 id
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7), fee(2L, 7)), List.of(fee(5L, 7)), List.of());
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));

        RemindScanResult result = remindService.scan();

        assertEquals(3, result.scanned());
        assertEquals(3, result.created());
        // 扫描范围：今天 到 今天 + 最远的节点（30 天）
        verify(patentFeeMapper).selectUnpaidDueBetween(TODAY, TODAY.plusDays(30), 0L, 100);
        verify(patentFeeMapper).selectUnpaidDueBetween(TODAY, TODAY.plusDays(30), 2L, 100);
        verify(patentFeeMapper).selectUnpaidDueBetween(TODAY, TODAY.plusDays(30), 5L, 100);
    }

    @Test
    public void testScanSkipsTemplateWhenReceiverIsBlank() throws Exception {
        // 年费记录上没留邮箱：邮件模板没有接收人，跳过；短信照常
        PatentFeeDO fee = fee(1L, 7);
        fee.setOwnerEmail("");
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee), List.of());

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.created());
        ArgumentCaptor<NotifySendReqVO> captor = ArgumentCaptor.forClass(NotifySendReqVO.class);
        verify(notifyApi).send(captor.capture());
        assertEquals("PATENT_FEE_DUE_SMS", captor.getValue().getTemplateCode());
    }

    @Test
    public void testScanSkipsTemplateOfUnsupportedChannel() throws Exception {
        // 配了一个本项目没有实现的渠道（例如站内信）：跳过，不让一条坏配置拖垮整轮扫描
        when(notifyApi.templates(anyList())).thenReturn(List.of(new TemplateInfo("IN_APP_TEMPLATE", "IN_APP")));
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7)), List.of());

        RemindScanResult result = remindService.scan();

        assertEquals(0, result.created());
        assertEquals(1, result.scanned());
        // 模板的渠道还是向接入服务问了，但没有提交任何提醒
        verify(notifyApi, never()).send(any());
    }

    // ====================================
    // 重复和失败
    // ====================================

    @Test
    public void testDuplicateBizKeyIsCountedNotFailed() throws Exception {
        // 这个提醒节点已经生成过了：接入服务那边 notify_request.biz_key 的唯一索引把第二次挡了下来，回答 409
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7)), List.of());
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));
        when(notifyApi.send(any())).thenThrow(new ServiceException(ErrorCode.BIZ_KEY_DUPLICATE));

        RemindScanResult result = remindService.scan();

        assertEquals(0, result.created());
        assertEquals(1, result.duplicated());
        assertEquals(0, result.failed());
    }

    @Test
    public void testApiBeingUnreachableIsCountedAsFailedAndLockIsReleased() throws Exception {
        // 接入服务连不上（服务之间调用的异常，不是它回答的业务错误）：每一条都算失败，扫描不会中断，锁照常释放。
        // 这些提醒在接入服务那边没有 notify_request，下一轮扫描还会生成
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7), fee(2L, 7)), List.of());
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));
        when(notifyApi.send(any()))
                .thenThrow(new UpstreamUnavailableException("提交通知", new ResourceAccessException("I/O error: Connection refused")));

        RemindScanResult result = remindService.scan();

        assertEquals(2, result.scanned());
        assertEquals(2, result.failed(), "两条都没提交成功，都算失败");
        assertEquals(0, result.created());
        assertEquals(0, result.duplicated(), "没提交成功不能算成「重复」");
        assertFalse(result.circuitOpen(), "只是调用失败，熔断器还没打开，扫描照常走完");
        verify(lock).unlock();
    }

    @Test
    public void testTemplatesCannotBeFetched() throws Exception {
        // 一开始就取不到模板（接入服务不可用）：这一轮扫描做不成，异常往上抛，锁要释放。
        // 抛出去的是 503（依赖的服务暂时不可用），不是原来的网络异常：调接口的人看得出问题不在定时服务自己
        when(notifyApi.templates(anyList()))
                .thenThrow(new UpstreamUnavailableException("取模板", new ResourceAccessException("I/O error: Connection refused")));

        ServiceException ex = assertThrows(ServiceException.class, () -> remindService.scan());

        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        assertTrue(ex.getMessage().contains("这一轮提醒扫描没有做"), ex.getMessage());
        assertTrue(ex.getMessage().contains("Connection refused"), "带上原始原因，方便排查：" + ex.getMessage());

        // 连年费记录都没开始扫，一条提醒也没提交
        verifyNoInteractions(patentFeeMapper);
        verify(lock).unlock();
    }

    @Test
    public void testTemplatesBlockedByTheCircuitBreaker() throws Exception {
        // 取模板这一步就被熔断器挡住（刚才连续几次调用接入服务都失败）：这一轮不做，同样是 503，原因写明是熔断器打开
        when(notifyApi.templates(anyList()))
                .thenThrow(new UpstreamCircuitOpenException(NotifyApiGateway.TEMPLATES_RESOURCE, "取模板", null));

        ServiceException ex = assertThrows(ServiceException.class, () -> remindService.scan());

        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        assertTrue(ex.getMessage().contains("熔断器已打开"), ex.getMessage());
        verifyNoInteractions(patentFeeMapper);
        verify(lock).unlock();
    }

    @Test
    public void testScanStopsEarlyOnceTheCircuitBreakerOpens() throws Exception {
        // 三条年费记录：第一条提交成功，第二条调用失败，到第三条时熔断器已经打开。
        // 熔断之后的调用发出去也只是干等超时，所以这一轮到这里为止，后面不再处理
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7), fee(2L, 7), fee(3L, 7)), List.of(fee(4L, 7)), List.of());
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));
        when(notifyApi.send(any()))
                .thenReturn("request-id")
                .thenThrow(new UpstreamUnavailableException("提交通知", new ResourceAccessException("I/O error: Read timed out")))
                .thenThrow(new UpstreamCircuitOpenException(NotifyApiGateway.SEND_RESOURCE, "提交通知", null));

        RemindScanResult result = remindService.scan();

        assertTrue(result.circuitOpen());
        assertEquals(3, result.scanned(), "处理到第三条就停了");
        assertEquals(1, result.created());
        assertEquals(1, result.failed());
        // 一共只发出去三次调用；熔断之后的那一次不算失败，它本来就没有发出去，这条提醒留到下一轮
        verify(notifyApi, times(3)).send(any());
        // 后面那一批年费记录这一轮根本没去查
        verify(patentFeeMapper, times(1)).selectUnpaidDueBetween(any(), any(), anyLong(), anyInt());
        verify(lock).unlock();
    }

    @Test
    public void testOtherFailureIsCountedAndScanContinues() throws Exception {
        // 模板不存在之类的错误：记一次失败，继续处理后面的记录
        when(patentFeeMapper.selectUnpaidDueBetween(any(), any(), anyLong(), anyInt()))
                .thenReturn(List.of(fee(1L, 7), fee(2L, 7)), List.of());
        lenient().when(notifyApi.templates(anyList())).thenReturn(List.of(template("EMAIL")));
        when(notifyApi.send(any()))
                .thenThrow(new ServiceException(ErrorCode.NOT_FOUND, "模板不存在"))
                .thenReturn("request-id");

        RemindScanResult result = remindService.scan();

        assertEquals(1, result.failed());
        assertEquals(1, result.created());
    }

    // ====================================
    // 新增演示数据
    // ====================================

    @Test
    public void testAddPatentFee() {
        PatentFeeCreateReqVO reqVO = reqVO();

        remindService.addPatentFee(reqVO);

        ArgumentCaptor<PatentFeeDO> captor = ArgumentCaptor.forClass(PatentFeeDO.class);
        verify(patentFeeMapper).insert(captor.capture());
        assertEquals("ZL2024-E-005", captor.getValue().getPatentNo());
        assertEquals("qianqi@example.com", captor.getValue().getOwnerEmail());
        assertEquals("", captor.getValue().getOwnerPhone(), "没填的联系方式存成空串，和建表的默认值一致");
        assertEquals(0, captor.getValue().getPaid());
        assertEquals(LocalDate.of(2027, 1, 10), captor.getValue().getDueDate());
    }

    @Test
    public void testAddPatentFeeRequiresAtLeastOneContact() {
        // 邮箱和手机号都没填：这条记录永远收不到提醒，直接拒绝
        PatentFeeCreateReqVO reqVO = reqVO();
        reqVO.setOwnerEmail(" ");

        ServiceException ex = assertThrows(ServiceException.class, () -> remindService.addPatentFee(reqVO));

        assertEquals(ErrorCode.BAD_REQUEST.getCode(), ex.getCode());
        verify(patentFeeMapper, never()).insert(any(PatentFeeDO.class));
    }

    @Test
    public void testAddPatentFeeRejectsDuplicatePatentNo() {
        when(patentFeeMapper.insert(any(PatentFeeDO.class)))
                .thenThrow(new DuplicateKeyException("Duplicate entry for key 'uk_patent_no'"));

        ServiceException ex = assertThrows(ServiceException.class, () -> remindService.addPatentFee(reqVO()));

        assertEquals(ErrorCode.PATENT_NO_DUPLICATE.getCode(), ex.getCode());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static void assertFalseSkipped(RemindScanResult result) {
        assertTrue(!result.skipped(), "这一轮应该真的扫描了");
    }

    private static TemplateInfo template(String channel) {
        return new TemplateInfo("PATENT_FEE_DUE_" + channel, channel);
    }

    /**
     * 一条还剩 daysLeft 天到期的年费记录，邮箱和手机号都留了
     */
    private static PatentFeeDO fee(Long id, long daysLeft) {
        PatentFeeDO fee = new PatentFeeDO();
        fee.setId(id);
        fee.setPatentNo("ZL-" + id);
        fee.setPatentName("某种电池");
        fee.setOwnerName("张三");
        fee.setOwnerEmail("owner@example.com");
        fee.setOwnerPhone("1380000000" + id);
        fee.setDueDate(TODAY.plusDays(daysLeft));
        fee.setPaid(0);
        return fee;
    }

    private static PatentFeeCreateReqVO reqVO() {
        PatentFeeCreateReqVO reqVO = new PatentFeeCreateReqVO();
        reqVO.setPatentNo("ZL2024-E-005");
        reqVO.setPatentName("一种柔性显示屏模组");
        reqVO.setOwnerName("钱七");
        reqVO.setOwnerEmail("qianqi@example.com");
        reqVO.setDueDate(LocalDate.of(2027, 1, 10));
        return reqVO;
    }
}
