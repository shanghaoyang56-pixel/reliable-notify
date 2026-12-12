package com.reliable.notify.api.service.outbox;

import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.fault.FaultInjector;
import com.reliable.notify.common.fault.FaultPoint;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.messaging.Message;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Outbox 转发器的单元测试：Mapper 和 RocketMQTemplate 全部 Mock
 */
@ExtendWith(MockitoExtension.class)
class OutboxServiceImplTest {

    private static final String TOPIC = "notify-send-topic";

    @InjectMocks
    private OutboxServiceImpl outboxService;

    @Mock
    private OutboxMessageMapper outboxMessageMapper;
    @Mock
    private RocketMQTemplate rocketMQTemplate;
    @Mock
    private FaultInjector faultInjector;

    @BeforeEach
    void setUp() {
        // @Value 注入的参数在单元测试里不会生效，手动设成和 application.yml 一样的值
        ReflectionTestUtils.setField(outboxService, "batchSize", 100);
        ReflectionTestUtils.setField(outboxService, "backoffBaseSeconds", 1);
        ReflectionTestUtils.setField(outboxService, "backoffMaxSeconds", 30);
    }

    @Test
    public void testRelayBatchEmpty() {
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of());

        assertEquals(0, outboxService.relayBatch());

        // 没有待投递的消息时，不应该去碰 MQ
        verifyNoInteractions(rocketMQTemplate);
    }

    @Test
    public void testRelayBatchAllSent() {
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of(newMessage(1L, 0), newMessage(2L, 0)));
        when(rocketMQTemplate.syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any()))
                .thenReturn(sendResult(SendStatus.SEND_OK));

        int sent = outboxService.relayBatch();

        assertEquals(2, sent);
        verify(outboxMessageMapper).markSent(1L);
        verify(outboxMessageMapper).markSent(2L);
        verify(outboxMessageMapper, never()).markRetry(anyLong(), anyInt());
    }

    @Test
    public void testRelayBatchStopsAtFirstFailure() {
        // 两条待投递，第一条就发送失败
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of(newMessage(1L, 0), newMessage(2L, 3)));
        when(rocketMQTemplate.syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any()))
                .thenThrow(new RuntimeException("connect to broker failed"));

        int sent = outboxService.relayBatch();

        assertEquals(0, sent);
        // 失败的那条：退避 1 << 0 = 1 秒
        verify(outboxMessageMapper).markRetry(1L, 1);
        // Broker 大概率整体不可用，所以第二条不再尝试，留给下一轮
        verify(rocketMQTemplate, times(1)).syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any());
        verify(outboxMessageMapper, never()).markSent(anyLong());
    }

    @Test
    public void testRelayBatchBackoffGrowsWithRetryCount() {
        // 已经失败过 4 次，这次再失败就退避 1 << 4 = 16 秒
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of(newMessage(7L, 4)));
        when(rocketMQTemplate.syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any()))
                .thenThrow(new RuntimeException("connect to broker failed"));

        outboxService.relayBatch();

        verify(outboxMessageMapper).markRetry(7L, 16);
    }

    @Test
    public void testRelayBatchTreatsNonOkSendStatusAsFailure() {
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of(newMessage(1L, 0)));
        when(rocketMQTemplate.syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any()))
                .thenReturn(sendResult(SendStatus.FLUSH_DISK_TIMEOUT));

        outboxService.relayBatch();

        // 没有拿到 SEND_OK 就不算成功，不能标 SENT
        verify(outboxMessageMapper).markRetry(1L, 1);
        verify(outboxMessageMapper, never()).markSent(anyLong());
    }

    @Test
    public void testRelayBatchCrashBetweenSendAndMark() {
        // 模拟「MQ 已发成功，还没来得及改 SENT 就崩溃」
        when(outboxMessageMapper.selectNewBatch(100)).thenReturn(List.of(newMessage(1L, 0)));
        when(rocketMQTemplate.syncSend(eq(TOPIC), ArgumentMatchers.<Message<String>>any()))
                .thenReturn(sendResult(SendStatus.SEND_OK));
        doThrow(new IllegalStateException("故障注入")).when(faultInjector).check(FaultPoint.AFTER_SEND_BEFORE_MARK);

        // 这个异常不能被当成「投递失败」吞掉，必须抛出去让事务回滚
        assertThrows(IllegalStateException.class, () -> outboxService.relayBatch());

        // 既没标 SENT，也没记失败：事务回滚后这一行原样保持 NEW，下一轮会重发
        verify(outboxMessageMapper, never()).markSent(anyLong());
        verify(outboxMessageMapper, never()).markRetry(anyLong(), anyInt());
    }

    private static OutboxMessageDO newMessage(Long id, int retryCount) {
        OutboxMessageDO message = new OutboxMessageDO();
        message.setId(id);
        message.setRequestId("req-" + id);
        message.setTopic(TOPIC);
        message.setPayload("{\"requestId\":\"req-" + id + "\",\"bizKey\":\"k\"}");
        message.setRetryCount(retryCount);
        return message;
    }

    private static SendResult sendResult(SendStatus status) {
        SendResult result = new SendResult();
        result.setSendStatus(status);
        return result;
    }
}
