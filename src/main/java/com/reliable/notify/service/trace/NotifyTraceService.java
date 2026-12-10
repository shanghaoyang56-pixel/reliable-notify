package com.reliable.notify.service.trace;

import com.reliable.notify.controller.vo.NotifyTraceRespVO;

public interface NotifyTraceService {

    /**
     * 查一条通知的全链路：请求、outbox 消息、每个接收人的发送记录和状态变更历史
     *
     * @throws com.reliable.notify.common.ServiceException 请求不存在
     */
    NotifyTraceRespVO getTrace(String requestId);
}
