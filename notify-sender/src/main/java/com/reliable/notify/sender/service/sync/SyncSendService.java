package com.reliable.notify.sender.service.sync;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.Channel;
import com.reliable.notify.sender.channel.ChannelHandler;
import com.reliable.notify.sender.channel.SendMessage;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifySendReqVO;
import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.common.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.sender.service.template.TemplateRenderer;
import jakarta.annotation.Resource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import com.reliable.notify.sender.service.sync.SyncSendService;

/**
 * 同步对照用的发送：在请求线程里渲染模板、调用渠道，然后才返回。
 *
 * 它不写 notify_request、不写 outbox、不进 RocketMQ，所以没有不丢不重的保证，也没有限流、频次去重、失败重试。
 * 放在这里只是为了在压测时和异步接口比一比接口延迟，说明「接口只落库就返回」换来了多少收益。
 * 默认不加载这个 Bean，要用 notify.compare.sync-endpoint-enabled=true 打开
 */
@Service
@ConditionalOnProperty(name = "notify.compare.sync-endpoint-enabled", havingValue = "true")
public class SyncSendService {

    @Resource
    private NotifyTemplateMapper notifyTemplateMapper;
    @Resource
    private TemplateRenderer templateRenderer;

    /**
     * 每个渠道一个处理器，和异步链路用的是同一批
     */
    private final Map<Channel, ChannelHandler> handlers = new EnumMap<>(Channel.class);

    public SyncSendService(List<ChannelHandler> handlerList) {
        for (ChannelHandler handler : handlerList) {
            handlers.put(handler.channel(), handler);
        }
    }

    /**
     * 同步发送：所有接收人都发完了才返回。渠道发送失败时异常原样抛出
     */
    public void send(NotifySendReqVO reqVO) {
        // 1. 校验模板存在
        NotifyTemplateDO template = notifyTemplateMapper.selectOne(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).eq(NotifyTemplateDO::getCode, reqVO.getTemplateCode()));
        if (template == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "模板不存在：" + reqVO.getTemplateCode());
        }
        Channel channel;
        try {
            channel = Channel.valueOf(template.getChannel());
        } catch (IllegalArgumentException ex) {
            throw new ServiceException(ErrorCode.BAD_REQUEST, "模板对应的渠道无法识别：" + template.getChannel());
        }
        ChannelHandler handler = handlers.get(channel);
        if (handler == null) {
            throw new ServiceException(ErrorCode.BAD_REQUEST, "没有「" + channel + "」渠道的处理器");
        }

        // 2. 渲染一次，逐个接收人发送
        Map<String, Object> params = reqVO.getParams() != null ? reqVO.getParams() : Map.of();
        String title = templateRenderer.render(template.getTitle(), params);
        String content = templateRenderer.render(template.getContent(), params);
        for (String receiver : reqVO.getReceivers()) {
            handler.send(new SendMessage(null, null, receiver, title, content));
        }
    }
}
