package com.reliable.notify.sender.service.record;

import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.channel.ChannelHandler;
import com.reliable.notify.sender.channel.InvalidReceiverException;
import com.reliable.notify.sender.channel.SendMessage;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import com.reliable.notify.sender.service.dedup.DedupTicket;
import com.reliable.notify.sender.service.dedup.FrequencyDeduper;
import com.reliable.notify.sender.service.internal.NotifyApiGateway;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.sender.service.quiet.QuietHours;
import com.reliable.notify.sender.service.ratelimit.ChannelRateLimiter;
import com.reliable.notify.sender.service.template.TemplateRenderer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.SocketTimeoutException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.reliable.notify.sender.service.record.SendRecordStatus.DEAD;
import static com.reliable.notify.sender.service.record.SendRecordStatus.PENDING;
import static com.reliable.notify.sender.service.record.SendRecordStatus.SENDING;
import static com.reliable.notify.sender.service.record.SendRecordStatus.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 消费状态机的单元测试：Mapper、TransitionService、和接入服务打交道的那一层（NotifyApiGateway）全部 Mock。
 * 消费要用的数据都在消息体里，由下面 givenRequest / givenTemplate 两个方法来造。
 * 验证的是「什么情况下发、什么情况下跳过、失败了往哪个状态走、要不要让 RocketMQ 重试」这些判断
 */
@ExtendWith(MockitoExtension.class)
class SendRecordServiceImplTest {

    private static final String REQUEST_ID = "req-1";
    private static final String BIZ_KEY = "patent-fee:1:2026-12-10";
    private static final String TEMPLATE_CODE = "PATENT_FEE_DUE_EMAIL";
    private static final String RECEIVER = "zhangsan@example.com";
    private static final Long RECORD_ID = 100L;

    /**
     * 抢占之后拿到的号（这次是第几次尝试）
     */
    private static final int ATTEMPT = 1;

    @Mock
    private SendRecordMapper sendRecordMapper;
    @Mock
    private NotifyApiGateway notifyApi;
    @Mock
    private SendRecordTransitionService transitionService;
    @Mock
    private ChannelHandler emailHandler;
    @Mock
    private QuietHours quietHours;
    @Mock
    private FrequencyDeduper frequencyDeduper;
    @Mock
    private ChannelRateLimiter rateLimiter;

    private SendRecordServiceImpl sendRecordService;

    private List<String> receivers;
    private Map<String, Object> params;
    private OutboxPayload.Template template;

    @BeforeEach
    void setUp() {
        when(emailHandler.channel()).thenReturn(Channel.EMAIL);
        sendRecordService = new SendRecordServiceImpl(List.of(emailHandler));
        ReflectionTestUtils.setField(sendRecordService, "sendRecordMapper", sendRecordMapper);
        ReflectionTestUtils.setField(sendRecordService, "notifyApiGateway", notifyApi);
        ReflectionTestUtils.setField(sendRecordService, "transitionService", transitionService);
        ReflectionTestUtils.setField(sendRecordService, "templateRenderer", new TemplateRenderer());
        ReflectionTestUtils.setField(sendRecordService, "errorClassifier", new ChannelErrorClassifier());
        ReflectionTestUtils.setField(sendRecordService, "quietHours", quietHours);
        ReflectionTestUtils.setField(sendRecordService, "frequencyDeduper", frequencyDeduper);
        ReflectionTestUtils.setField(sendRecordService, "rateLimiter", rateLimiter);

        // 发送前的三道检查默认都放行。很多用例走不到其中某一道，所以声明成宽松的桩，不然 Mockito 会报「多余的桩」
        lenient().when(quietHours.shouldDefer(anyBoolean())).thenReturn(Optional.empty());
        lenient().when(frequencyDeduper.reserve(any(), any(), any(), any())).thenReturn(DedupTicket.pass());
        lenient().when(rateLimiter.tryAcquire(any())).thenReturn(true);
    }

    // ====================================
    // 消费
    // ====================================

    @Test
    public void testConsumeSendsAndMarksSuccess() {
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("您好 ${name}", "正文 ${name}");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);

        sendRecordService.consume(payload());

        // 渲染好了再交给渠道处理器
        ArgumentCaptor<SendMessage> messageCaptor = ArgumentCaptor.forClass(SendMessage.class);
        verify(emailHandler).send(messageCaptor.capture());
        assertEquals(RECEIVER, messageCaptor.getValue().receiver());
        assertEquals("您好 张三", messageCaptor.getValue().title());
        assertEquals("正文 张三", messageCaptor.getValue().content());
        assertEquals(RECORD_ID, messageCaptor.getValue().recordId());
        verify(transitionService).markSuccess(RECORD_ID, REQUEST_ID, ATTEMPT);
        verify(transitionService, never()).markFailure(anyLong(), anyString(), anyInt(), anyBoolean(), anyString());
        // 频次名额是按发送记录的 ID 占的
        verify(frequencyDeduper).reserve(eq(TEMPLATE_CODE), any(), eq(RECEIVER), eq(RECORD_ID));
    }

    @Test
    void ambiguousSmtpFailureDoesNotTriggerRetry() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("title", "content");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        doThrow(new org.springframework.mail.MailSendException("timeout")).when(emailHandler).send(any());
        sendRecordService.consume(payload());
        verify(transitionService).markUnknown(RECORD_ID, REQUEST_ID, ATTEMPT);
        verify(transitionService, never()).markFailure(anyLong(), anyString(), anyInt(), anyBoolean(), anyString());
    }

    @Test
    public void testConsumeUsesItsOwnAttemptForEveryTransition() {
        // 这是第 4 次尝试：抢占拿到 4 号，之后改状态带的都必须是 4。
        // 号不对的写入会被数据库拒绝，这正是它要挡的情况（见 SendRecordFencingTest）
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("您好 ${name}", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 4);

        sendRecordService.consume(payload());

        verify(transitionService).markSuccess(RECORD_ID, REQUEST_ID, 4);
    }

    @Test
    public void testConsumeSkipsRecordThatAlreadySucceeded() {
        // 同一条消息第二次投递：记录已经是 SUCCESS，不能再发
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, SUCCESS));

        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        assertNeverSent();
        verify(transitionService, never()).markSending(anyLong(), anyString());
    }

    @Test
    public void testConsumeSkipsRecordInSendingOrTerminalStates() {
        // SENDING（别的线程正在发）、FAILED、DEAD、FILTERED 也都跳过
        for (SendRecordStatus status : List.of(SENDING, SendRecordStatus.FAILED, DEAD, SendRecordStatus.FILTERED)) {
            givenRequest(List.of(RECEIVER), Map.of());
            givenTemplate("标题", "正文");
            givenExistingRecord(record(RECORD_ID, status));

            sendRecordService.consume(payload());
        }

        assertNeverSent();
    }

    @Test
    public void testConsumeSkipsWhenAnotherThreadWinsTheRace() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        // PENDING → SENDING 的条件更新影响了 0 行：别的线程刚好抢先了
        when(transitionService.markSending(RECORD_ID, REQUEST_ID)).thenReturn(null);

        sendRecordService.consume(payload());

        assertNeverSent();
        verify(transitionService, never()).markSuccess(anyLong(), anyString(), anyInt());
        // 没抢到发送权，也就不该去做发送前的检查
        verifyNoInteractions(quietHours, frequencyDeduper, rateLimiter);
    }

    @Test
    public void testConsumeDuplicateInsertLoadsExistingRecord() {
        // 重复投递时插入会撞唯一索引，这时应该查出已有记录继续走状态机，而不是报错
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        when(transitionService.createPendingRecord(REQUEST_ID, "EMAIL", RECEIVER))
                .thenThrow(new DuplicateKeyException("Duplicate entry for key 'uk_request_receiver'"));
        when(sendRecordMapper.selectOne(any())).thenReturn(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);

        sendRecordService.consume(payload());

        verify(emailHandler).send(any());
    }

    @Test
    public void testConsumeRetryableFailureThrowsAndResetsToPending() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        doThrow(new RuntimeException("发送失败", new SocketTimeoutException("Read timed out"))).when(emailHandler).send(any());

        // 抛异常 = 让 RocketMQ 重新投递
        assertThrows(RetryableSendException.class, () -> sendRecordService.consume(payload()));

        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, ATTEMPT, true, "SocketTimeoutException：Read timed out");
        verify(transitionService, never()).markSuccess(anyLong(), anyString(), anyInt());
    }

    @Test
    public void testConsumeNonRetryableFailureMarksFailedWithoutThrowing() {
        givenRequest(List.of("not-an-email"), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING, "not-an-email"));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        doThrow(new InvalidReceiverException("邮箱地址不合法：not-an-email")).when(emailHandler).send(any());

        // 不抛异常 = 确认消费，不浪费重试次数
        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, ATTEMPT, false,
                "InvalidReceiverException：邮箱地址不合法：not-an-email");
    }

    @Test
    public void testConsumeMissingTemplateVariableIsNotRetryable() {
        // 模板用到了 ${dueDate}，但请求里没有这个变量
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("标题", "专利将于 ${dueDate} 到期");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);

        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        // 渲染就失败了，根本没走到渠道
        assertNeverSent();
        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, ATTEMPT, false, "TemplateRenderException：模板变量缺失：dueDate");
    }

    @Test
    public void testConsumeOneRetryableReceiverMakesWholeMessageRetry() {
        // 两个接收人：第一个成功，第二个失败。整条消息要重新投递（下一次第一个会被状态机跳过）
        String ok = "ok@example.com";
        String bad = "bad@example.com";
        givenRequest(List.of(ok, bad), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(1L, PENDING, ok));
        givenExistingRecord(record(2L, PENDING, bad));
        givenMarkSendingSucceeds(1L, ATTEMPT);
        givenMarkSendingSucceeds(2L, ATTEMPT);
        // 只有 bad 会超时。用 doAnswer 而不是「按参数匹配的桩」：严格模式下 Mockito 遇到不匹配的参数会自己抛异常
        doAnswer(invocation -> {
            SendMessage message = invocation.getArgument(0);
            if (bad.equals(message.receiver())) {
                throw new RuntimeException("发送失败", new SocketTimeoutException("Read timed out"));
            }
            return null;
        }).when(emailHandler).send(any());

        assertThrows(RetryableSendException.class, () -> sendRecordService.consume(payload()));

        verify(transitionService).markSuccess(1L, REQUEST_ID, ATTEMPT);
        verify(transitionService).markFailure(eq(2L), eq(REQUEST_ID), eq(ATTEMPT), eq(true), anyString());
    }

    @Test
    public void testConsumeCompensationMessageOnlyHandlesOneRecord() {
        // 补偿消息带 recordId：只处理这一条记录
        givenRequest(List.of("a@example.com", "b@example.com"), Map.of());
        givenTemplate("标题", "正文");
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, PENDING, "b@example.com"));
        givenExistingRecord(record(RECORD_ID, PENDING, "b@example.com"));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);

        sendRecordService.consume(payload().forRecord(RECORD_ID));

        // 只处理了 b，没有碰 a
        verify(transitionService, never()).createPendingRecord(REQUEST_ID, "EMAIL", "a@example.com");
        verify(emailHandler).send(argThat(m -> "b@example.com".equals(m.receiver())));
    }

    @Test
    public void testConsumeOldFormatMessageIsCompletedByAskingTheApi() {
        // 拆分之前提交的消息体不带内容。发送服务向接入服务取回完整的消息体之后照常发送，升级那一刻在路上的消息不丢
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("您好 ${name}", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY));

        verify(emailHandler).send(argThat(m -> "您好 张三".equals(m.title())));
        verify(transitionService).markSuccess(RECORD_ID, REQUEST_ID, ATTEMPT);
    }

    @Test
    public void testConsumeOldFormatMessageThatTargetsOneRecordKeepsTargettingIt() {
        // 被推迟之后重新投递的旧格式消息带着 recordId。补全之后仍然只针对那一条记录
        givenRequest(List.of("a@example.com", "b@example.com"), Map.of());
        givenTemplate("标题", "正文");
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, PENDING, "b@example.com"));
        givenExistingRecord(record(RECORD_ID, PENDING, "b@example.com"));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY, RECORD_ID));

        verify(transitionService, never()).createPendingRecord(REQUEST_ID, "EMAIL", "a@example.com");
        verify(emailHandler).send(argThat(m -> "b@example.com".equals(m.receiver())));
    }

    @Test
    public void testConsumeOldFormatMessageIsDroppedWhenTheApiHasNoSuchRequest() {
        // 接入服务说「没有这个请求」，重试也没有意义：不抛异常，直接确认消费
        when(notifyApi.payloadOf(REQUEST_ID)).thenThrow(new ServiceException(ErrorCode.NOT_FOUND, "通知请求不存在"));

        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        assertNeverSent();
        verifyNoInteractions(transitionService);
    }

    @Test
    public void testConsumeOldFormatMessageIsRetriedWhenTheApiIsDown() {
        // 接入服务连不上：抛异常让 RocketMQ 稍后重新投递，不能当成「请求不存在」丢掉
        when(notifyApi.payloadOf(REQUEST_ID)).thenThrow(new ResourceAccessException("I/O error"));

        ServiceException ex = assertThrows(ServiceException.class,
                () -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        verifyNoInteractions(transitionService);
    }

    // ====================================
    // 发送前的三道检查：夜间屏蔽、频次去重、渠道限流
    // ====================================

    @Test
    public void testConsumeDefersWhenInQuietHours() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        LocalDateTime until = LocalDateTime.of(2026, 12, 11, 8, 0);
        when(quietHours.shouldDefer(anyBoolean())).thenReturn(Optional.of(until));
        when(quietHours.reason()).thenReturn("夜间屏蔽");

        // 不抛异常 = 确认消费。这条消息由延迟的 outbox 消息带回来，不需要 RocketMQ 重试
        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        assertNeverSent();
        verify(transitionService).deferUntil(eq(payload()), argThat(r -> RECORD_ID.equals(r.getId())), eq(ATTEMPT), eq("夜间屏蔽"), eq(until));
        verify(transitionService, never()).markSuccess(anyLong(), anyString(), anyInt());
        // 推迟的消息不走后面的检查：不占频次名额，也不取限流令牌
        verifyNoInteractions(frequencyDeduper, rateLimiter);
    }

    @Test
    public void testConsumeMarksFilteredWhenFrequencyExceeded() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        when(frequencyDeduper.reserve(eq(TEMPLATE_CODE), any(), eq(RECEIVER), eq(RECORD_ID)))
                .thenReturn(DedupTicket.block("频次去重：同一接收人在 1440 分钟内最多发 3 条，已达到上限"));

        // 不抛异常 = 确认消费。超过频次上限是正常结果，不该让 RocketMQ 重试
        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        assertNeverSent();
        verify(transitionService).markFiltered(RECORD_ID, REQUEST_ID, ATTEMPT,
                "频次去重：同一接收人在 1440 分钟内最多发 3 条，已达到上限");
        verify(transitionService, never()).markFailure(anyLong(), anyString(), anyInt(), anyBoolean(), anyString());
        // 已经不发了，不再往下取限流令牌
        verify(rateLimiter, never()).tryAcquire(any());
    }

    @Test
    public void testConsumeDefersWhenRateLimited() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        AtomicInteger releases = new AtomicInteger();
        when(frequencyDeduper.reserve(any(), any(), any(), any())).thenReturn(DedupTicket.reserved(releases::incrementAndGet));
        when(rateLimiter.tryAcquire(Channel.EMAIL)).thenReturn(false);
        when(rateLimiter.describeRule(Channel.EMAIL)).thenReturn("每 1000 毫秒最多 20 条");
        // 这条记录之前没被推迟过，所以这是第 1 次
        when(rateLimiter.nextDeferDelayMs(Channel.EMAIL, 1)).thenReturn(1500L);

        // 不抛异常 = 确认消费。被限流不是发送失败，不占 RocketMQ 的重试次数
        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        assertNeverSent();
        // 记录退回 PENDING，并写了一条 1500 毫秒后投递的重新投递消息（带着这条通知的消息体，不用再去取）
        ArgumentCaptor<SendRecordDO> recordCaptor = ArgumentCaptor.forClass(SendRecordDO.class);
        verify(transitionService).deferForRateLimit(eq(payload()), recordCaptor.capture(), eq(ATTEMPT),
                eq("渠道限流（每 1000 毫秒最多 20 条），没有发送"), eq(1500L));
        assertEquals(RECORD_ID, recordCaptor.getValue().getId());
        verify(transitionService, never()).markFailure(anyLong(), anyString(), anyInt(), anyBoolean(), anyString());
        verify(transitionService, never()).markSuccess(anyLong(), anyString(), anyInt());
        // 这次没发出去，占到的频次名额要还回去，下一次重新处理时再重新占
        assertEquals(1, releases.get());
    }

    @Test
    public void testConsumeWaitsLongerEachTimeItIsDeferred() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        // 这条记录已经被限流推迟过 2 次
        SendRecordDO deferredTwice = record(RECORD_ID, PENDING);
        deferredTwice.setDeferCount(2);
        givenExistingRecord(deferredTwice);
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        when(rateLimiter.tryAcquire(Channel.EMAIL)).thenReturn(false);

        sendRecordService.consume(payload());

        // 等待时间按「第 3 次被推迟」算：默认按渠道配额排队，关闭排队时按次数退避
        verify(rateLimiter).nextDeferDelayMs(Channel.EMAIL, 3);
        verify(transitionService).deferForRateLimit(any(), any(), anyInt(), anyString(), anyLong());
    }

    @Test
    public void testConsumeReleasesFrequencySlotWhenChannelFails() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        AtomicInteger releases = new AtomicInteger();
        when(frequencyDeduper.reserve(any(), any(), any(), any())).thenReturn(DedupTicket.reserved(releases::incrementAndGet));
        doThrow(new InvalidReceiverException("邮箱地址不合法")).when(emailHandler).send(any());

        assertDoesNotThrow(() -> sendRecordService.consume(payload()));

        // 没发出去，名额还回去。不然同一条通知每重试一次就吃掉一个名额，重试几次就会被误判成「发得太频繁」
        assertEquals(1, releases.get());
    }

    @Test
    public void testConsumeKeepsFrequencySlotWhenSent() {
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("您好 ${name}", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, ATTEMPT);
        AtomicInteger releases = new AtomicInteger();
        when(frequencyDeduper.reserve(any(), any(), any(), any())).thenReturn(DedupTicket.reserved(releases::incrementAndGet));

        sendRecordService.consume(payload());

        verify(emailHandler).send(any());
        // 发出去了，这个名额就是这个窗口内实实在在的一次发送，不还
        assertEquals(0, releases.get());
    }

    // ====================================
    // 死信
    // ====================================

    @Test
    void deadLetterCreatesOnlyMissingRecipientsOnce() {
        givenRequest(List.of(RECEIVER, "other@example.com", "other@example.com"), Map.of());
        givenTemplate("title", "content");
        when(sendRecordMapper.selectList(any())).thenReturn(List.of(record(1L, SUCCESS)));
        sendRecordService.markDead(payload());
        verify(transitionService).createMissingDeadRecord(REQUEST_ID, "EMAIL", "other@example.com");
        verify(transitionService, never()).createMissingDeadRecord(REQUEST_ID, "EMAIL", RECEIVER);
        verify(transitionService, never()).markDead(any());
        verifyNoInteractions(notifyApi);
        assertNeverSent();
    }

    @Test
    void legacyDeadLetterWithoutRecordsFetchesRecipients() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("title", "content");
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());
        sendRecordService.markDead(new OutboxPayload(REQUEST_ID, BIZ_KEY));
        verify(transitionService).createMissingDeadRecord(REQUEST_ID, "EMAIL", RECEIVER);
    }

    @Test
    void targetedDeadLetterCannotChangeAnotherRequest() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, PENDING));
        sendRecordService.markDead(new OutboxPayload("other", BIZ_KEY, RECORD_ID));
        verifyNoInteractions(transitionService, notifyApi);
    }

    @Test
    public void testMarkDeadOnlyTouchesRecordsNotYetFinal() {
        SendRecordDO pending = record(1L, PENDING);
        SendRecordDO sending = record(2L, SENDING);
        when(sendRecordMapper.selectList(any()))
                .thenReturn(List.of(pending, sending, record(3L, SUCCESS), record(4L, SendRecordStatus.FAILED)));
        when(transitionService.markDead(pending)).thenReturn(true);
        // 第二条刚好在这时发送成功了，没改成 DEAD
        when(transitionService.markDead(sending)).thenReturn(false);

        sendRecordService.markDead(new OutboxPayload(REQUEST_ID, BIZ_KEY));

        // SUCCESS 不用管；FAILED 是不可重试的失败，本来就不该重试，保持原样
        verify(transitionService).markDead(pending);
        verify(transitionService).markDead(sending);
        verify(transitionService, never()).markDead(argThat(r -> r.getId() >= 3L));
    }

    // ====================================
    // 人工补偿
    // ====================================

    @Test
    public void testRetryDeadRecord() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, DEAD));
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        // 这条通知的内容在接入服务那里
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());

        sendRecordService.retryDeadRecord(RECORD_ID);

        // DEAD → PENDING 和写重新投递的消息在同一个本地事务里，由 transitionService 完成。
        // 消息体是从接入服务取回来的那一份，只针对这一条记录
        verify(transitionService).retryDead(argThat(r -> RECORD_ID.equals(r.getId())), eq(payload()));
    }

    @Test
    public void testRetryRejectsRecordThatIsNotDead() {
        // 正在发送的记录不能补偿，否则会重复发送
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, SENDING));
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());
        doThrow(new ServiceException(ErrorCode.STATE_CONFLICT)).when(transitionService).retryDead(any(), any());

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        assertEquals(ErrorCode.STATE_CONFLICT.getCode(), ex.getCode());
    }

    @Test
    public void testRetryRecordNotFound() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(null);

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        // 记录都不存在，不用去接入服务取任何东西
        verifyNoInteractions(notifyApi, transitionService);
    }

    @Test
    public void testRetryAnswers503WhenTheApiIsDown() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, DEAD));
        when(notifyApi.payloadOf(REQUEST_ID)).thenThrow(new ResourceAccessException("I/O error"));

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        // 是「暂时不可用」，不是「这条记录不能补偿」：调用方知道该稍后重试
        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        // 没取到内容就不动记录
        verifyNoInteractions(transitionService);
    }

    @Test
    public void testRetryAnswers404WhenTheApiHasNoSuchRequest() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, DEAD));
        when(notifyApi.payloadOf(REQUEST_ID)).thenThrow(new ServiceException(ErrorCode.NOT_FOUND, "通知请求不存在"));

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        verifyNoInteractions(transitionService);
    }

    // ====================================
    // SENDING 超时
    // ====================================

    @Test
    public void testResetStaleSending() {
        when(sendRecordMapper.selectStaleSendingIds(2, 100)).thenReturn(List.of(1L, 2L, 3L));
        when(sendRecordMapper.selectById(1L)).thenReturn(record(1L, SENDING));
        when(sendRecordMapper.selectById(2L)).thenReturn(record(2L, SENDING));
        when(sendRecordMapper.selectById(3L)).thenReturn(record(3L, SENDING));
        // 三条记录都属于同一个请求
        when(notifyApi.payloadOf(REQUEST_ID)).thenReturn(payload());
        when(transitionService.resetStaleSending(eq(1L), eq(2), any())).thenReturn(true);
        when(transitionService.resetStaleSending(eq(2L), eq(2), any())).thenReturn(false);
        when(transitionService.resetStaleSending(eq(3L), eq(2), any())).thenReturn(true);

        // 第二条在重置前刚好变成了别的状态，所以只算重置了两条
        assertEquals(2, sendRecordService.resetStaleSending(2));
        // 同一个请求只向接入服务取了一次内容
        verify(notifyApi).payloadOf(REQUEST_ID);
        // 传给 transitionService 的是完整的消息体，由它负责改成只针对那一条记录
        verify(transitionService).resetStaleSending(eq(3L), eq(2), eq(payload()));
    }

    @Test
    public void testStaleRecordIsLeftAloneWhenItsContentCannotBeFetched() {
        // 三条记录分属三个请求，第二条的内容取不回来（接入服务不可用）：跳过它，继续处理第三条。
        // 第二条还是 SENDING，下一轮还会被查出来，不会漏
        SendRecordDO first = record(1L, SENDING);
        first.setRequestId("req-a");
        SendRecordDO second = record(2L, SENDING);
        second.setRequestId("req-b");
        SendRecordDO third = record(3L, SENDING);
        third.setRequestId("req-c");
        when(sendRecordMapper.selectStaleSendingIds(2, 100)).thenReturn(List.of(1L, 2L, 3L));
        when(sendRecordMapper.selectById(1L)).thenReturn(first);
        when(sendRecordMapper.selectById(2L)).thenReturn(second);
        when(sendRecordMapper.selectById(3L)).thenReturn(third);
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        when(notifyApi.payloadOf("req-a")).thenReturn(payload());
        when(notifyApi.payloadOf("req-b")).thenThrow(new ResourceAccessException("I/O error"));
        when(notifyApi.payloadOf("req-c")).thenReturn(payload());
        when(transitionService.resetStaleSending(eq(1L), eq(2), any())).thenReturn(true);
        when(transitionService.resetStaleSending(eq(3L), eq(2), any())).thenReturn(true);

        // 不抛异常：定时任务不会因为接入服务暂时不可用而中断
        assertEquals(2, sendRecordService.resetStaleSending(2));
        verify(transitionService, never()).resetStaleSending(eq(2L), anyInt(), any());
    }

    // ====================================
    // 辅助方法
    // ====================================

    /** 消息里的接收人和模板变量（单体时是 notify_request 表里的两列 JSON） */
    private void givenRequest(List<String> receivers, Map<String, Object> params) {
        this.receivers = receivers;
        this.params = params;
    }

    /** 消息里的模板快照（单体时是消费那一刻从 notify_template 表里读的） */
    private void givenTemplate(String title, String content) {
        this.template = new OutboxPayload.Template(title, content, false, null);
    }

    /**
     * 接入服务投递过来的那条消息：带发送所需的全部数据
     */
    private OutboxPayload payload() {
        return new OutboxPayload(REQUEST_ID, BIZ_KEY, null, "EMAIL", TEMPLATE_CODE, receivers, params, template);
    }

    /** 让「插入 PENDING 记录」这一步返回指定的记录，相当于这条消息之前投递过 */
    private void givenExistingRecord(SendRecordDO record) {
        when(transitionService.createPendingRecord(REQUEST_ID, "EMAIL", record.getReceiver())).thenReturn(record);
    }

    /** 渠道处理器一次都没有被调用过。不能对它用 verifyNoInteractions：构造 SendRecordServiceImpl 时会调一次 channel() */
    private void assertNeverSent() {
        verify(emailHandler, never()).send(any());
    }

    /** 让「抢占」成功，并返回指定的号 */
    private void givenMarkSendingSucceeds(Long recordId, int attempt) {
        when(transitionService.markSending(recordId, REQUEST_ID)).thenReturn(attempt);
    }

    private static SendRecordDO record(Long id, SendRecordStatus status) {
        return record(id, status, RECEIVER);
    }

    private static SendRecordDO record(Long id, SendRecordStatus status, String receiver) {
        SendRecordDO record = new SendRecordDO();
        record.setId(id);
        record.setRequestId(REQUEST_ID);
        record.setChannel("EMAIL");
        record.setReceiver(receiver);
        record.setStatus(status.name());
        record.setFailReason("");
        record.setAttempts(status == PENDING ? 0 : 1);
        return record;
    }
}
