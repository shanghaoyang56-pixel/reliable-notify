package com.reliable.notify.sender.controller;

import com.reliable.notify.common.vo.SendRecordRespVO;
import com.reliable.notify.sender.dal.dataobject.SendRecordDO;

/**
 * 把一条发送记录转成接口返回的对象。
 * 单体时它是 SendRecordRespVO 上的一个静态方法；拆分后 SendRecordDO 归发送服务、共享的 VO 在 common 里，
 * common 不能反过来依赖发送服务，所以转换单独放在发送服务这边
 */
final class SendRecordResponses {

    private SendRecordResponses() {
    }

    static SendRecordRespVO from(SendRecordDO record) {
        SendRecordRespVO respVO = new SendRecordRespVO();
        respVO.setId(record.getId());
        respVO.setRequestId(record.getRequestId());
        respVO.setChannel(record.getChannel());
        respVO.setReceiver(record.getReceiver());
        respVO.setStatus(record.getStatus());
        respVO.setAttempts(record.getAttempts());
        respVO.setFailReason(record.getFailReason());
        respVO.setUpdatedAt(record.getUpdatedAt());
        return respVO;
    }
}
