package com.reliable.notify.common.rpc;

import com.reliable.notify.common.vo.OutboxTraceRespVO;
import com.reliable.notify.common.vo.SendRecordTraceRespVO;

import java.util.List;

/**
 * 发送服务手里一个请求的链路数据，是它提供给接入服务的：
 * 接入服务的链路查询接口要把这些和自己的请求、outbox 消息拼在一起返回
 *
 * @param records    每个接收人一条发送记录，带完整的状态变更历史
 * @param sendOutbox 发送服务自己写的那些延迟投递消息（被推迟、人工补偿、超时重发时写的）
 */
public record SendTrace(List<SendRecordTraceRespVO> records, List<OutboxTraceRespVO> sendOutbox) {

    public static SendTrace empty() {
        return new SendTrace(List.of(), List.of());
    }
}
