package com.reliable.notify.sender.service.internal;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.reliable.notify.common.rpc.SendTrace;
import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordLogRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;
import com.reliable.notify.sender.dal.dataobject.SendRecordLogDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordLogMapper;
import com.reliable.notify.sender.dal.mysql.SendRecordMapper;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * 一个请求在发送服务这边的链路数据，提供给接入服务的链路查询接口。
 *
 * 发送记录、状态变更日志、send_outbox 都归发送服务，接入服务读不到，只能向这里要
 */
@Service
public class SendTraceService {

    @Resource
    private SendRecordMapper sendRecordMapper;
    @Resource
    private SendRecordLogMapper sendRecordLogMapper;
    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;

    /**
     * @return 每个接收人一条发送记录（带完整的状态变更历史），以及发送服务为这个请求写的延迟投递消息。
     *         这个请求还没被发送服务处理过时，两个列表都是空的
     */
    public SendTrace traceOf(String requestId) {
        // 1. 发送记录，以及每条记录的状态变更历史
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

        // 2. 发送服务自己写的延迟投递消息
        List<OutboxTraceRespVO> sendOutbox = new ArrayList<>();
        for (SendOutboxMessageDO sendOutboxMessage : sendOutboxMessageMapper.selectList(
                Wrappers.lambdaQuery(SendOutboxMessageDO.class)
                        .eq(SendOutboxMessageDO::getRequestId, requestId)
                        .orderByAsc(SendOutboxMessageDO::getId))) {
            OutboxTraceRespVO outboxTrace = new OutboxTraceRespVO();
            outboxTrace.setId(sendOutboxMessage.getId());
            outboxTrace.setStatus(sendOutboxMessage.getStatus());
            outboxTrace.setRetryCount(sendOutboxMessage.getRetryCount());
            outboxTrace.setPayload(sendOutboxMessage.getPayload());
            outboxTrace.setCreatedAt(sendOutboxMessage.getCreatedAt());
            outboxTrace.setUpdatedAt(sendOutboxMessage.getUpdatedAt());
            sendOutbox.add(outboxTrace);
        }
        return new SendTrace(records, sendOutbox);
    }
}
