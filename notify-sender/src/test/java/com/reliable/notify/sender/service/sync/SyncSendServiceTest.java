package com.reliable.notify.sender.service.sync;

import com.reliable.notify.common.Channel;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.sender.channel.ChannelHandler;
import com.reliable.notify.sender.channel.SendMessage;
import com.reliable.notify.sender.service.internal.NotifyApiGateway;
import com.reliable.notify.sender.service.template.TemplateRenderer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.ResourceAccessException;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 同步对照接口的单元测试：到接入服务取模板的那一层和渠道处理器全部 Mock。
 * 验证的是「在请求线程里渲染、逐个接收人调用渠道」这条最短的路径
 */
@ExtendWith(MockitoExtension.class)
class SyncSendServiceTest {

    @Mock
    private NotifyApiGateway notifyApi;
    @Mock
    private ChannelHandler emailHandler;
    @Mock
    private ChannelHandler smsHandler;

    private SyncSendService syncSendService;

    @BeforeEach
    void setUp() {
        when(emailHandler.channel()).thenReturn(Channel.EMAIL);
        when(smsHandler.channel()).thenReturn(Channel.SMS);
        syncSendService = new SyncSendService(List.of(emailHandler, smsHandler));
        ReflectionTestUtils.setField(syncSendService, "notifyApiGateway", notifyApi);
        ReflectionTestUtils.setField(syncSendService, "templateRenderer", new TemplateRenderer());
    }

    @Test
    public void testSendCallsChannelForEveryReceiver() {
        when(notifyApi.templateOf("PATENT_FEE_DUE_EMAIL"))
                .thenReturn(template("EMAIL", "您好 ${name}", "正文 ${name}"));

        syncSendService.send(reqVO("PATENT_FEE_DUE_EMAIL", List.of("a@example.com", "b@example.com")));

        // 内容渲染好了，每个接收人交给渠道处理器发一次
        ArgumentCaptor<SendMessage> captor = ArgumentCaptor.forClass(SendMessage.class);
        verify(emailHandler, times(2)).send(captor.capture());
        assertEquals(List.of("a@example.com", "b@example.com"),
                captor.getAllValues().stream().map(SendMessage::receiver).toList());
        assertEquals("您好 张三", captor.getAllValues().get(0).title());
        assertEquals("正文 张三", captor.getAllValues().get(0).content());
        verify(smsHandler, never()).send(any());
    }

    @Test
    public void testSendUsesTheChannelOfTheTemplate() {
        when(notifyApi.templateOf("PATENT_FEE_DUE_SMS")).thenReturn(template("SMS", "", "【专利平台】您好 ${name}"));

        syncSendService.send(reqVO("PATENT_FEE_DUE_SMS", List.of("13800000000")));

        verify(smsHandler).send(any());
        verify(emailHandler, never()).send(any());
    }

    @Test
    public void testSendTemplateNotFound() {
        // 模板表归接入服务：「模板不存在」是它回答的，原样告诉调用方
        when(notifyApi.templateOf("NOT_EXIST")).thenThrow(new ServiceException(ErrorCode.NOT_FOUND, "模板不存在：NOT_EXIST"));

        ServiceException ex = assertThrows(ServiceException.class,
                () -> syncSendService.send(reqVO("NOT_EXIST", List.of("a@example.com"))));

        assertEquals(ErrorCode.NOT_FOUND.getCode(), ex.getCode());
        verify(emailHandler, never()).send(any());
    }

    @Test
    public void testSendRejectsUnsupportedChannel() {
        // 配了一个本项目没有实现的渠道（例如站内信）
        when(notifyApi.templateOf("IN_APP_TEMPLATE")).thenReturn(template("IN_APP", "", "正文"));

        ServiceException ex = assertThrows(ServiceException.class,
                () -> syncSendService.send(reqVO("IN_APP_TEMPLATE", List.of("a@example.com"))));

        assertEquals(ErrorCode.BAD_REQUEST.getCode(), ex.getCode());
        verify(emailHandler, never()).send(any());
    }

    @Test
    public void testSendAnswers503WhenTheApiIsDown() {
        // 取不到模板是因为接入服务连不上（不是「模板不存在」）：告诉调用方这是暂时的故障，稍后重试
        when(notifyApi.templateOf("PATENT_FEE_DUE_EMAIL")).thenThrow(new ResourceAccessException("I/O error"));

        ServiceException ex = assertThrows(ServiceException.class,
                () -> syncSendService.send(reqVO("PATENT_FEE_DUE_EMAIL", List.of("a@example.com"))));

        assertEquals(ErrorCode.UPSTREAM_UNAVAILABLE.getCode(), ex.getCode());
        verify(emailHandler, never()).send(any());
    }

    private static TemplateDetail template(String channel, String title, String content) {
        return new TemplateDetail("PATENT_FEE_DUE_" + channel, channel, title, content, false, null);
    }

    private static NotifySendReqVO reqVO(String templateCode, List<String> receivers) {
        NotifySendReqVO reqVO = new NotifySendReqVO();
        reqVO.setBizKey("compare:1");
        reqVO.setTemplateCode(templateCode);
        reqVO.setReceivers(receivers);
        reqVO.setParams(Map.of("name", "张三"));
        return reqVO;
    }
}
