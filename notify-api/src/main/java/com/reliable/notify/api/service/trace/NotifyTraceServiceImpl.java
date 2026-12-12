package com.reliable.notify.api.service.trace;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import com.reliable.notify.common.vo.NotifyTraceRespVO;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordLogRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.common.dal.dataobject.NotifyRequestDO;
import com.reliable.notify.common.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.common.dal.dataobject.SendRecordDO;
import com.reliable.notify.common.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.common.dal.mysql.NotifyRequestMapper;
import com.reliable.notify.common.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.common.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.common.dal.mysql.SendRecordMapper;
import com.reliable.notify.common.notify.NotifyRequestJsonParser;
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
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private NotifyRequestJsonParser requestJsonParser;

    @Override
    public NotifyTraceRespVO getTrace(String requestId) {
        // 1. 通知请求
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

        // 2. outbox 消息
        List<OutboxTraceRespVO> outbox = new ArrayList<>();
        for (OutboxMessageDO outboxMessage : outboxMessageMapper.selectList(
                Wrappers.lambdaQuery(OutboxMessageDO.class)
                        .eq(OutboxMessageDO::getRequestId, requestId)
                        .orderByAsc(OutboxMessageDO::getId))) {
            OutboxTraceRespVO outboxTrace = new OutboxTraceRespVO();
            outboxTrace.setId(outboxMessage.getId());
            outboxTrace.setStatus(outboxMessage.getStatus());
            outboxTrace.setRetryCount(outboxMessage.getRetryCount());
            outboxTrace.setPayload(outboxMessage.getPayload());
            outboxTrace.setCreatedAt(outboxMessage.getCreatedAt());
            outboxTrace.setUpdatedAt(outboxMessage.getUpdatedAt());
            outbox.add(outboxTrace);
        }
        trace.setOutbox(outbox);

        // 3. 发送记录，以及每条记录的状态变更历史
        List<SendRecordTraceRespVO> records = new ArrayList<>();
        for (SendRecordDO sendRecord : sendRecordMapper.selectList(
                Wrappers.lambdaQuery(SendRecordDO.class)
                        .eq(SendRecordDO::getRequestId, requestId)
                        .orderByAsc(SendRecordDO::getId))) {
            SendRecordTraceRespVO recordTrace = new SendRecordTraceRespVO();
            recordTrace.setId(sendRecord.getId());
            recordTrace.setChannel(sendRecord.getChannel());
            recordTrace.setReceiver(sendRecord.getReceiver());
            recordTrace.setStatus(sendRecord.getStatus());
            recordTrace.setAttempts(sendRecord.getAttempts());
            recordTrace.setDeferCount(sendRecord.getDeferCount());
            recordTrace.setFailReason(sendRecord.getFailReason());
            recordTrace.setContent(sendRecord.getContent());
            recordTrace.setCreatedAt(sendRecord.getCreatedAt());
            recordTrace.setUpdatedAt(sendRecord.getUpdatedAt());

            List<SendRecordLogRespVO> logs = new ArrayList<>();
            for (SendRecordLogDO sendRecordLog : sendRecordLogMapper.selectList(
                    Wrappers.lambdaQuery(SendRecordLogDO.class)
                            .eq(SendRecordLogDO::getRecordId, sendRecord.getId())
                            .orderByAsc(SendRecordLogDO::getId))) {
                SendRecordLogRespVO logVO = new SendRecordLogRespVO();
                logVO.setFromStatus(sendRecordLog.getFromStatus());
                logVO.setToStatus(sendRecordLog.getToStatus());
                logVO.setDetail(sendRecordLog.getDetail());
                logVO.setCreatedAt(sendRecordLog.getCreatedAt());
                logs.add(logVO);
            }
            recordTrace.setLogs(logs);
            records.add(recordTrace);
        }
        trace.setRecords(records);
        return trace;
    }
}
