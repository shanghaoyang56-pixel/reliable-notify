package com.reliable.notify.api.service.notify;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.api.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.api.service.outbox.OutboxWriter;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.fault.FaultInjector;
import com.reliable.notify.common.fault.FaultPoint;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.vo.NotifySendReqVO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 发送接口的单元测试：Mapper 全部 Mock，不连数据库。
 * 重点验证两件事：两张表写的是同一个 requestId；各种失败情况下不会写出半截数据。
 * 另外验证消息体里带上了发送所需的全部数据：发送服务的数据库账号读不到通知请求和模板，它只能靠消息体
 */
@ExtendWith(MockitoExtension.class)
class NotifyServiceImplTest {

    @InjectMocks
    private NotifyServiceImpl notifyService;

    @Mock
    private NotifyTemplateMapper notifyTemplateMapper;
    @Mock
    private NotifyRequestMapper notifyRequestMapper;
    @Mock
    private OutboxWriter outboxWriter;
    @Mock
    private FaultInjector faultInjector;
    @Mock
    private BacklogGuard backlogGuard;

    @BeforeEach
    void setUp() {
        // @Resource 注入的对象在单元测试里不会生效，手动塞进去
        ReflectionTestUtils.setField(notifyService, "objectMapper", new ObjectMapper());
    }

    @Test
    public void urgentFlagComesFromTemplate() {
        var urgent = template();
        urgent.setUrgent(true);
        when(notifyTemplateMapper.selectOne(any())).thenReturn(urgent);
        notifyService.send(reqVO());
        verify(backlogGuard).check(true);
    }

    @Test
    public void testSendSuccess() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());
        ArgumentCaptor<NotifyRequestDO> requestCaptor = ArgumentCaptor.forClass(NotifyRequestDO.class);

        String requestId = notifyService.send(reqVO());

        // notify_request 写了一行，渠道是从模板带过来的
        verify(notifyRequestMapper).insert(requestCaptor.capture());
        NotifyRequestDO request = requestCaptor.getValue();
        assertEquals(requestId, request.getRequestId());
        assertEquals("EMAIL", request.getChannel());
        // receivers、params 以 JSON 字符串落库
        assertEquals("[\"zhangsan@example.com\"]", request.getReceivers());
        assertEquals("{\"name\":\"张三\"}", request.getParams());
        // outbox 写的是同一个 requestId
        ArgumentCaptor<OutboxPayload> payloadCaptor = ArgumentCaptor.forClass(OutboxPayload.class);
        verify(outboxWriter).insert(payloadCaptor.capture());
        assertEquals(requestId, payloadCaptor.getValue().requestId());
    }

    @Test
    public void testMessageCarriesEverythingNeededToSend() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());

        notifyService.send(reqVO());

        // 消息体里有渠道、模板编码、接收人、模板变量，以及模板在提交那一刻的内容。
        // 有了这些，发送服务不用回表读通知请求和模板（它的账号也读不到）
        ArgumentCaptor<OutboxPayload> payloadCaptor = ArgumentCaptor.forClass(OutboxPayload.class);
        verify(outboxWriter).insert(payloadCaptor.capture());
        OutboxPayload payload = payloadCaptor.getValue();
        assertEquals("patent-fee:1001:2026-12-10", payload.bizKey());
        assertEquals(null, payload.recordId(), "提交时写的是针对全部接收人的消息");
        assertEquals("EMAIL", payload.channel());
        assertEquals("PATENT_FEE_DUE_EMAIL", payload.templateCode());
        assertEquals(List.of("zhangsan@example.com"), payload.receivers());
        assertEquals(Map.of("name", "张三"), payload.params());
        assertEquals("【年费到期提醒】您的专利 ${patentName} 将于 ${dueDate} 到期", payload.template().title());
        assertEquals("您好 ${name}", payload.template().content());
        assertEquals(false, payload.template().urgent());
        assertEquals("{\"windowMinutes\":60,\"maxCount\":3}", payload.template().dedupRule());
        assertTrue(payload.isComplete());
    }

    @Test
    public void testSendTemplateNotFound() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(null);

        ServiceException ex = assertThrows(ServiceException.class, () -> notifyService.send(reqVO()));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        // 模板不存在时什么都不能写
        verifyNoInteractions(notifyRequestMapper, outboxWriter);
    }

    @Test
    public void testSendDuplicateBizKey() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());
        // 模拟 biz_key 唯一索引冲突
        when(notifyRequestMapper.insert(any(NotifyRequestDO.class)))
                .thenThrow(new DuplicateKeyException("Duplicate entry for key 'uk_biz_key'"));

        ServiceException ex = assertThrows(ServiceException.class, () -> notifyService.send(reqVO()));

        assertEquals(ErrorCode.BIZ_KEY_DUPLICATE.getCode(), ex.getCode());
        // 请求都没写进去，outbox 更不能写
        verifyNoInteractions(outboxWriter);
    }

    @Test
    public void testSendOutboxInsertFailurePropagates() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());
        doThrow(new DataIntegrityViolationException("模拟 outbox 写入失败"))
                .when(outboxWriter).insert(any());

        // 异常必须原样抛出去：抛出去，事务才会回滚，前一步写入的 notify_request 才会一起撤销。
        // 如果在这里 try/catch 把异常吞掉，就会留下「有请求、没有待投递消息」的脏数据
        assertThrows(DataIntegrityViolationException.class, () -> notifyService.send(reqVO()));
    }

    @Test
    public void testSendRegistersCrashHookThatFiresOnlyAfterCommit() {
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());
        // 假装现在在事务里：登记「事务提交之后」才执行的动作
        TransactionSynchronizationManager.initSynchronization();
        try {
            notifyService.send(reqVO());

            // 恰好登记了一个。写库的过程中不触发，提交之后才触发：这样测出来的才是「写库之后崩溃」，
            // 而不是事务回滚
            List<TransactionSynchronization> synchronizations = TransactionSynchronizationManager.getSynchronizations();
            assertEquals(1, synchronizations.size());
            verify(faultInjector, never()).check(FaultPoint.AFTER_TX_COMMIT);
            synchronizations.get(0).afterCommit();
            verify(faultInjector).check(FaultPoint.AFTER_TX_COMMIT);
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    public void testSendWithoutTransactionDoesNotRegisterCrashHook() {
        // 不在事务里（比如单元测试直接调用这个方法）：没有可以登记的地方，不报错
        when(notifyTemplateMapper.selectOne(any())).thenReturn(template());

        notifyService.send(reqVO());

        assertFalse(TransactionSynchronizationManager.isSynchronizationActive());
        verify(faultInjector, never()).check(FaultPoint.AFTER_TX_COMMIT);
    }

    private static NotifyTemplateDO template() {
        NotifyTemplateDO template = new NotifyTemplateDO();
        template.setCode("PATENT_FEE_DUE_EMAIL");
        template.setChannel("EMAIL");
        template.setTitle("【年费到期提醒】您的专利 ${patentName} 将于 ${dueDate} 到期");
        template.setContent("您好 ${name}");
        template.setUrgent(false);
        template.setDedupRule("{\"windowMinutes\":60,\"maxCount\":3}");
        return template;
    }

    private static NotifySendReqVO reqVO() {
        NotifySendReqVO reqVO = new NotifySendReqVO();
        reqVO.setBizKey("patent-fee:1001:2026-12-10");
        reqVO.setTemplateCode("PATENT_FEE_DUE_EMAIL");
        reqVO.setReceivers(List.of("zhangsan@example.com"));
        reqVO.setParams(Map.of("name", "张三"));
        return reqVO;
    }
}
