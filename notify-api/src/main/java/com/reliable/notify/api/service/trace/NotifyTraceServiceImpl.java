package com.reliable.notify.api.service.trace;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.api.client.NotifySenderClient;
import com.reliable.notify.api.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.api.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.api.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.api.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.api.service.notify.NotifyRequestJsonParser;
import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.rpc.SendTrace;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * 链路查询：把一条通知在接入服务这里的数据（通知请求、它写的 outbox 消息）和在发送服务那边的数据
 * （发送记录、状态变更历史、发送服务写的延迟投递消息）拼在一起返回。
 *
 * 两部分数据归两个服务，只能向发送服务去要。要不到的时候（发送服务停了、卡住了，参见 application.yml 里的 Feign 超时）
 * 不整个报错：接入服务自己的那一部分照样返回，缺的部分在 missingParts 里标出来。
 * 「发送服务不可用」和「发送服务那边还没有数据」是两回事，后者返回的是空列表，前者对应的部分是 null
 */
@Slf4j
@Service
public class NotifyTraceServiceImpl implements NotifyTraceService {

    /**
     * 两个部分都在发送服务那边，向它要一次。要不到就是两样一起缺
     */
    private static final List<String> SENDER_PARTS = List.of(NotifyTraceRespVO.MISSING_RECORDS, NotifyTraceRespVO.MISSING_SEND_OUTBOX);

    @Resource
    private NotifyRequestMapper notifyRequestMapper;
    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private NotifyRequestJsonParser requestJsonParser;
    @Resource
    private NotifySenderClient notifySenderClient;

    @Override
    public NotifyTraceRespVO getTrace(String requestId) {
        // 1. 通知请求。这张表归接入服务，直接查
        NotifyRequestDO request = notifyRequestMapper.selectOne(
                Wrappers.lambdaQuery(NotifyRequestDO.class).eq(NotifyRequestDO::getRequestId, requestId));
        if (request == null) {
            throw new ServiceException(ErrorCode.NOT_FOUND, "通知请求不存在：" + requestId);
        }
        NotifyTraceRespVO trace = new NotifyTraceRespVO();
        trace.setRequestId(request.getRequestId());
        trace.setBizKey(request.getBizKey());
        trace.setTemplateCode(request.getTemplateCode());
        trace.setChannel(request.getChannel());
        trace.setReceivers(requestJsonParser.receivers(request));
        trace.setParams(requestJsonParser.params(request));
        trace.setCreatedAt(request.getCreatedAt());

        // 2. 接入服务自己写的 outbox 消息，也是直接查
        List<OutboxTraceRespVO> outbox = new ArrayList<>();
        for (OutboxMessageDO outboxMessage : outboxMessageMapper.selectList(
                Wrappers.lambdaQuery(OutboxMessageDO.class)
                        .eq(OutboxMessageDO::getRequestId, requestId)
                        .orderByAsc(OutboxMessageDO::getId))) {
            outbox.add(toOutboxTrace(outboxMessage));
        }
        trace.setOutbox(outbox);

        // 3. 发送记录、状态变更历史、发送服务自己写的延迟投递消息。这些归发送服务，别的账号读不到，只能向它要，
        //    到这里是一次服务之间的调用（单体时是同一个库里直接查）
        SendTrace sendTrace = sendTraceOf(requestId);
        if (sendTrace == null) {
            // 要不到：这两部分是 null，并在 missingParts 里写明。查链路的人看得出「是没有」还是「没查到」
            trace.setRecords(null);
            trace.setSendOutbox(null);
            trace.setMissingParts(SENDER_PARTS);
        } else {
            trace.setRecords(sendTrace.records());
            trace.setSendOutbox(sendTrace.sendOutbox());
            trace.setMissingParts(List.of());
        }
        return trace;
    }

    /**
     * 向发送服务取这个请求在它那边的链路数据。
     *
     * @return 链路数据；发送服务不可用（连不上、超时、答非所问）时返回 null，不让整个查询失败
     */
    private SendTrace sendTraceOf(String requestId) {
        try {
            CommonResult<SendTrace> result = notifySenderClient.sendTrace(requestId);
            if (result == null || result.getData() == null) {
                throw new IllegalStateException("发送服务没有返回请求 " + requestId + " 的链路数据");
            }
            return result.getData();
        } catch (RuntimeException ex) {
            log.warn("[getTrace][发送服务暂时不可用，链路里缺它那部分的数据。requestId: {}。原因: {}]", requestId, ex.toString());
            return null;
        }
    }

    private static OutboxTraceRespVO toOutboxTrace(OutboxMessageDO outboxMessage) {
        OutboxTraceRespVO outboxTrace = new OutboxTraceRespVO();
        outboxTrace.setId(outboxMessage.getId());
        outboxTrace.setStatus(outboxMessage.getStatus());
        outboxTrace.setRetryCount(outboxMessage.getRetryCount());
        outboxTrace.setPayload(outboxMessage.getPayload());
        outboxTrace.setCreatedAt(outboxMessage.getCreatedAt());
        outboxTrace.setUpdatedAt(outboxMessage.getUpdatedAt());
        return outboxTrace;
    }
}
