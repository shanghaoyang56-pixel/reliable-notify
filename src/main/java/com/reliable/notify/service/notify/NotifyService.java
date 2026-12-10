package com.reliable.notify.service.notify;

import com.reliable.notify.controller.vo.NotifySendReqVO;

public interface NotifyService {

    /**
     * 提交一条通知：在同一个本地事务里写 notify_request 和 outbox_message，提交后立即返回 requestId
     *
     * @param reqVO 发送请求
     * @return 请求号
     */
    String send(NotifySendReqVO reqVO);
}
