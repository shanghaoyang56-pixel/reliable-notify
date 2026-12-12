package com.reliable.notify.api.service.internal;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.api.dal.dataobject.NotifyTemplateDO;
import com.reliable.notify.api.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.NotifyTemplateMapper;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.api.service.notify.NotifyRequestJsonParser;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.mq.OutboxPayload;
import com.reliable.notify.common.rpc.TemplateDetail;
import com.reliable.notify.common.rpc.TemplateInfo;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 提供给别的服务的内部数据。别的服务的数据库账号读不到这里的表，只能通过这些方法拿
 */
@Slf4j
@Service
public class InternalNotifyService {

    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private NotifyTemplateMapper notifyTemplateMapper;
    @Resource
    private NotifyRequestJsonParser requestJsonParser;
    @Resource
    private ObjectMapper objectMapper;

    // ====================================
    // 消息体
    // ====================================

    /**
     * 一个请求最初提交时的消息体（带发送所需的全部数据，不针对某一条发送记录）。
     *
     * 发送服务自己手里的消息不够完整时来取：拆分之前提交的旧格式消息，或者消息体坏了
     *
     * @throws com.reliable.notify.common.ServiceException 请求或模板不存在
     */
    public OutboxPayload payloadOf(String requestId) {
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getRequestId, requestId));
        if (request == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "通知请求不存在：" + requestId);
        }

        // 正常情况消息体原样存在 outbox 里，取最早的那一条（一个请求在这里只有一条）
        OutboxMessageDO outbox = outboxMessageMapper.selectOne(Wrappers.lambdaQuery(OutboxMessageDO.class)
                .eq(OutboxMessageDO::getRequestId, requestId)
                .orderByAsc(OutboxMessageDO::getId)
                .last("LIMIT 1"));
        if (outbox != null) {
            OutboxPayload stored = parse(outbox.getPayload());
            if (stored.isComplete()) {
                return stored.forRecord(null);
            }
            log.warn("[payloadOf][outbox 里的消息体不完整，从请求和模板里补全。requestId: {}]", requestId);
        }
        return buildPayload(request);
    }

    private OutboxPayload buildPayload(NotifyRequestDO request) {
        NotifyTemplateDO template = notifyTemplateMapper.selectOne(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).eq(NotifyTemplateDO::getCode, request.getTemplateCode()));
        if (template == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "模板不存在：" + request.getTemplateCode());
        }
        return new OutboxPayload(request.getRequestId(), request.getBizKey(), null,
                request.getChannel(), request.getTemplateCode(),
                requestJsonParser.receivers(request), requestJsonParser.params(request),
                new OutboxPayload.Template(template.getTitle(), template.getContent(), template.getUrgent(),
                        template.getDedupRule()));
    }

    private OutboxPayload parse(String json) {
        try {
            return objectMapper.readValue(json, OutboxPayload.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("解析 outbox 消息体失败：" + json, ex);
        }
    }

    // ====================================
    // 模板
    // ====================================

    /**
     * 按配置里的顺序取出这些模板的编码和渠道。配置了但不存在的模板不返回
     *
     * @return 每个模板一项，顺序和 codes 一致；找不到的没有
     */
    public List<TemplateInfo> templateInfos(List<String> codes) {
        if (codes == null || codes.isEmpty()) {
            return List.of();
        }
        Map<String, NotifyTemplateDO> byCode = new HashMap<>();
        for (NotifyTemplateDO template : notifyTemplateMapper.selectList(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).in(NotifyTemplateDO::getCode, codes))) {
            byCode.put(template.getCode(), template);
        }
        List<TemplateInfo> result = new ArrayList<>();
        for (String code : codes) {
            NotifyTemplateDO template = byCode.get(code);
            if (template != null) {
                result.add(new TemplateInfo(template.getCode(), template.getChannel()));
            }
        }
        return result;
    }

    /**
     * 一份模板的完整内容
     *
     * @throws com.reliable.notify.common.ServiceException 模板不存在
     */
    public TemplateDetail templateOf(String code) {
        NotifyTemplateDO template = notifyTemplateMapper.selectOne(
                Wrappers.lambdaQuery(NotifyTemplateDO.class).eq(NotifyTemplateDO::getCode, code));
        if (template == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "模板不存在：" + code);
        }
        return new TemplateDetail(template.getCode(), template.getChannel(), template.getTitle(), template.getContent(),
                template.getUrgent(), template.getDedupRule());
    }
}
