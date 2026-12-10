package com.reliable.notify.service.record;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.channel.Channel;
import com.reliable.notify.channel.ChannelHandler;
import com.reliable.notify.channel.InvalidReceiverException;
import com.reliable.notify.channel.SendMessage;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.dal.dataobject.SendRecordDO;
import com.reliable.notify.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.dal.mysql.SendRecordMapper;
import com.reliable.notify.service.notify.NotifyRequestJsonParser;
import com.reliable.notify.service.outbox.OutboxPayload;
import com.reliable.notify.service.outbox.OutboxWriter;
import com.reliable.notify.service.template.TemplateRenderer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Map;

import static com.reliable.notify.service.record.SendRecordStatus.DEAD;
import static com.reliable.notify.service.record.SendRecordStatus.PENDING;
import static com.reliable.notify.service.record.SendRecordStatus.SENDING;
import static com.reliable.notify.service.record.SendRecordStatus.SUCCESS;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 消费状态机的单元测试：Mapper 和 TransitionService 全部 Mock。
 * 验证的是「什么情况下发、什么情况下跳过、失败了往哪个状态走、要不要让 RocketMQ 重试」这些判断
 */
@ExtendWith(MockitoExtension.class)
class SendRecordServiceImplTest {

    private static final String REQUEST_ID = "req-1";
    private static final String BIZ_KEY = "patent-fee:1:2026-12-10";
    private static final String TEMPLATE_CODE = "PATENT_FEE_DUE_EMAIL";
    private static final String RECEIVER = "zhangsan@example.com";
    private static final Long RECORD_ID = 100L;

    @Mock
    private SendRecordMapper sendRecordMapper;
    @Mock
    private SendRecordLogMapper sendRecordLogMapper;
    @Mock
    private NotifyRequestMapper notifyRequestMapper;
    @Mock
    private NotifyTemplateMapper notifyTemplateMapper;
    @Mock
    private OutboxWriter outboxWriter;
    @Mock
    private SendRecordTransitionService transitionService;
    @Mock
    private ChannelHandler emailHandler;

    private SendRecordServiceImpl sendRecordService;

    @BeforeEach
    void setUp() {
        when(emailHandler.channel()).thenReturn(Channel.EMAIL);
        sendRecordService = new SendRecordServiceImpl(List.of(emailHandler));
        ReflectionTestUtils.setField(sendRecordService, "sendRecordMapper", sendRecordMapper);
        ReflectionTestUtils.setField(sendRecordService, "sendRecordLogMapper", sendRecordLogMapper);
        ReflectionTestUtils.setField(sendRecordService, "notifyRequestMapper", notifyRequestMapper);
        ReflectionTestUtils.setField(sendRecordService, "notifyTemplateMapper", notifyTemplateMapper);
        ReflectionTestUtils.setField(sendRecordService, "outboxWriter", outboxWriter);
        ReflectionTestUtils.setField(sendRecordService, "transitionService", transitionService);
        ReflectionTestUtils.setField(sendRecordService, "templateRenderer", new TemplateRenderer());
        ReflectionTestUtils.setField(sendRecordService, "errorClassifier", new ChannelErrorClassifier());
        NotifyRequestJsonParser requestJsonParser = new NotifyRequestJsonParser();
        ReflectionTestUtils.setField(requestJsonParser, "objectMapper", new ObjectMapper());
        ReflectionTestUtils.setField(sendRecordService, "requestJsonParser", requestJsonParser);
    }

    // ====================================
    // 消费
    // ====================================

    @Test
    public void testConsumeSendsAndMarksSuccess() {
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("您好 ${name}", "正文 ${name}");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 1);

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY));

        // 渲染好了再交给渠道处理器
        ArgumentCaptor<SendMessage> messageCaptor = ArgumentCaptor.forClass(SendMessage.class);
        verify(emailHandler).send(messageCaptor.capture());
        assertEquals(RECEIVER, messageCaptor.getValue().receiver());
        assertEquals("您好 张三", messageCaptor.getValue().title());
        assertEquals("正文 张三", messageCaptor.getValue().content());
        assertEquals(RECORD_ID, messageCaptor.getValue().recordId());
        verify(transitionService).markSuccess(RECORD_ID, REQUEST_ID);
        verify(transitionService, never()).markFailure(anyLong(), anyString(), anyBoolean(), anyString());
    }

    @Test
    public void testConsumeSkipsRecordThatAlreadySucceeded() {
        // 同一条消息第二次投递：记录已经是 SUCCESS，不能再发
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, SUCCESS));

        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        assertNeverSent();
        verify(transitionService, never()).markSending(anyLong(), anyString(), anyInt());
    }

    @Test
    public void testConsumeSkipsRecordInSendingOrTerminalStates() {
        // SENDING（别的线程正在发）、FAILED、DEAD、FILTERED 也都跳过
        for (SendRecordStatus status : List.of(SENDING, SendRecordStatus.FAILED, DEAD, SendRecordStatus.FILTERED)) {
            givenRequest(List.of(RECEIVER), Map.of());
            givenTemplate("标题", "正文");
            givenExistingRecord(record(RECORD_ID, status));

            sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY));
        }

        assertNeverSent();
    }

    @Test
    public void testConsumeSkipsWhenAnotherThreadWinsTheRace() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        // PENDING → SENDING 的条件更新影响了 0 行：别的线程刚好抢先了
        when(transitionService.markSending(RECORD_ID, REQUEST_ID, 1)).thenReturn(false);

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY));

        assertNeverSent();
        verify(transitionService, never()).markSuccess(anyLong(), anyString());
    }

    @Test
    public void testConsumeDuplicateInsertLoadsExistingRecord() {
        // 重复投递时插入会撞唯一索引，这时应该查出已有记录继续走状态机，而不是报错
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        when(transitionService.createPendingRecord(REQUEST_ID, "EMAIL", RECEIVER))
                .thenThrow(new DuplicateKeyException("Duplicate entry for key 'uk_request_receiver'"));
        when(sendRecordMapper.selectOne(any())).thenReturn(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 1);

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY));

        verify(emailHandler).send(any());
    }

    @Test
    public void testConsumeRetryableFailureThrowsAndResetsToPending() {
        givenRequest(List.of(RECEIVER), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 1);
        doThrow(new RuntimeException("发送失败", new SocketTimeoutException("Read timed out"))).when(emailHandler).send(any());

        // 抛异常 = 让 RocketMQ 重新投递
        assertThrows(RetryableSendException.class, () -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, true, "SocketTimeoutException：Read timed out");
        verify(transitionService, never()).markSuccess(anyLong(), anyString());
    }

    @Test
    public void testConsumeNonRetryableFailureMarksFailedWithoutThrowing() {
        givenRequest(List.of("not-an-email"), Map.of());
        givenTemplate("标题", "正文");
        givenExistingRecord(record(RECORD_ID, PENDING, "not-an-email"));
        givenMarkSendingSucceeds(RECORD_ID, 1);
        doThrow(new InvalidReceiverException("邮箱地址不合法：not-an-email")).when(emailHandler).send(any());

        // 不抛异常 = 确认消费，不浪费重试次数
        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, false, "InvalidReceiverException：邮箱地址不合法：not-an-email");
    }

    @Test
    public void testConsumeMissingTemplateVariableIsNotRetryable() {
        // 模板用到了 ${dueDate}，但请求里没有这个变量
        givenRequest(List.of(RECEIVER), Map.of("name", "张三"));
        givenTemplate("标题", "专利将于 ${dueDate} 到期");
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 1);

        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        // 渲染就失败了，根本没走到渠道
        assertNeverSent();
        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, false, "TemplateRenderException：模板变量缺失：dueDate");
    }

    @Test
    public void testConsumeMissingTemplateMarksFailed() {
        givenRequest(List.of(RECEIVER), Map.of());
        when(notifyTemplateMapper.selectOne(any())).thenReturn(null);
        givenExistingRecord(record(RECORD_ID, PENDING));
        givenMarkSendingSucceeds(RECORD_ID, 1);

        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        verify(transitionService).markFailure(RECORD_ID, REQUEST_ID, false, "ChannelSendException：模板不存在：" + TEMPLATE_CODE);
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
        givenMarkSendingSucceeds(1L, 1);
        givenMarkSendingSucceeds(2L, 1);
        // 只有 bad 会超时。用 doAnswer 而不是「按参数匹配的桩」：严格模式下 Mockito 遇到不匹配的参数会自己抛异常
        doAnswer(invocation -> {
            SendMessage message = invocation.getArgument(0);
            if (bad.equals(message.receiver())) {
                throw new RuntimeException("发送失败", new SocketTimeoutException("Read timed out"));
            }
            return null;
        }).when(emailHandler).send(any());

        assertThrows(RetryableSendException.class, () -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        verify(transitionService).markSuccess(1L, REQUEST_ID);
        verify(transitionService).markFailure(eq(2L), eq(REQUEST_ID), eq(true), anyString());
    }

    @Test
    public void testConsumeCompensationMessageOnlyHandlesOneRecord() {
        // 补偿消息带 recordId：只处理这一条记录
        givenRequest(List.of("a@example.com", "b@example.com"), Map.of());
        givenTemplate("标题", "正文");
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, PENDING, "b@example.com"));
        givenExistingRecord(record(RECORD_ID, PENDING, "b@example.com"));
        givenMarkSendingSucceeds(RECORD_ID, 1);

        sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY, RECORD_ID));

        // 只处理了 b，没有碰 a
        verify(transitionService, never()).createPendingRecord(REQUEST_ID, "EMAIL", "a@example.com");
        verify(emailHandler).send(argThat(m -> "b@example.com".equals(m.receiver())));
    }

    @Test
    public void testConsumeRequestNotFoundIsDropped() {
        when(notifyRequestMapper.selectOne(any())).thenReturn(null);

        // 找不到请求，重试也没有意义：不抛异常，直接确认消费
        assertDoesNotThrow(() -> sendRecordService.consume(new OutboxPayload(REQUEST_ID, BIZ_KEY)));

        assertNeverSent();
        verifyNoInteractions(transitionService);
    }

    // ====================================
    // 死信
    // ====================================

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
        when(sendRecordMapper.casStatus(RECORD_ID, "DEAD", "PENDING", "")).thenReturn(1);

        sendRecordService.retryDeadRecord(RECORD_ID);

        // 状态变更日志 + 重新写 outbox（只针对这一条记录）
        ArgumentCaptor<SendRecordLogDO> logCaptor = ArgumentCaptor.forClass(SendRecordLogDO.class);
        verify(sendRecordLogMapper).insert(logCaptor.capture());
        assertEquals("DEAD", logCaptor.getValue().getFromStatus());
        assertEquals("PENDING", logCaptor.getValue().getToStatus());
        assertTrue(logCaptor.getValue().getDetail().contains("人工补偿"));
        verify(outboxWriter).insert(REQUEST_ID, BIZ_KEY, RECORD_ID);
    }

    @Test
    public void testRetryRejectsRecordThatIsNotDead() {
        // 正在发送的记录不能补偿，否则会重复发送
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(record(RECORD_ID, SENDING));
        when(sendRecordMapper.casStatus(RECORD_ID, "DEAD", "PENDING", "")).thenReturn(0);

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        assertEquals(ErrorCode.STATE_CONFLICT.getCode(), ex.getCode());
        verifyNoInteractions(outboxWriter, sendRecordLogMapper);
    }

    @Test
    public void testRetryRecordNotFound() {
        when(sendRecordMapper.selectById(RECORD_ID)).thenReturn(null);

        ServiceException ex = assertThrows(ServiceException.class, () -> sendRecordService.retryDeadRecord(RECORD_ID));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
    }

    // ====================================
    // SENDING 超时
    // ====================================

    @Test
    public void testResetStaleSending() {
        when(sendRecordMapper.selectStaleSendingIds(2, 100)).thenReturn(List.of(1L, 2L, 3L));
        when(transitionService.resetStaleSending(1L, 2)).thenReturn(true);
        when(transitionService.resetStaleSending(2L, 2)).thenReturn(false);
        when(transitionService.resetStaleSending(3L, 2)).thenReturn(true);

        // 第二条在重置前刚好变成了别的状态，所以只算重置了两条
        assertEquals(2, sendRecordService.resetStaleSending(2));
    }

    // ====================================
    // 辅助方法
    // ====================================

    private void givenRequest(List<String> receivers, Map<String, Object> params) {
        NotifyRequestDO request = new NotifyRequestDO();
        request.setRequestId(REQUEST_ID);
        request.setBizKey(BIZ_KEY);
        request.setTemplateCode(TEMPLATE_CODE);
        request.setChannel("EMAIL");
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            request.setReceivers(objectMapper.writeValueAsString(receivers));
            request.setParams(objectMapper.writeValueAsString(params));
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
        when(notifyRequestMapper.selectOne(any())).thenReturn(request);
    }

    private void givenTemplate(String title, String content) {
        NotifyTemplateDO template = new NotifyTemplateDO();
        template.setCode(TEMPLATE_CODE);
        template.setChannel("EMAIL");
        template.setTitle(title);
        template.setContent(content);
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template);
    }

    /** 让「插入 PENDING 记录」这一步返回指定的记录，相当于这条消息之前投递过 */
    private void givenExistingRecord(SendRecordDO record) {
        when(transitionService.createPendingRecord(REQUEST_ID, "EMAIL", record.getReceiver())).thenReturn(record);
    }

/** 渠道处理器一次都没有被调用过。不能对它用 verifyNoInteractions：构造 SendRecordServiceImpl 时会调一次 channel() */
    private void assertNeverSent() {
        verify(emailHandler, never()).send(any());
    }

    private void givenMarkSendingSucceeds(Long recordId, int attempt) {
        when(transitionService.markSending(recordId, REQUEST_ID, attempt)).thenReturn(true);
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
