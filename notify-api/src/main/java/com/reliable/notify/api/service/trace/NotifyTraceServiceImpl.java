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
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class NotifyTraceServiceImpl implements NotifyTraceService {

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
        trace.setRecords(sendTrace.records());
        trace.setSendOutbox(sendTrace.sendOutbox());
        return trace;
    }

    /**
     * 向发送服务取这个请求在它那边的链路数据
     */
    private SendTrace sendTraceOf(String requestId) {
        CommonResult<SendTrace> result = notifySenderClient.sendTrace(requestId);
        if (result == null || result.getData() == null) {
            throw new IllegalStateException("发送服务没有返回请求 " + requestId + " 的链路数据");
        }
        return result.getData();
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
