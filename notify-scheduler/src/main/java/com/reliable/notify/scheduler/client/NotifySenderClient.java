package com.reliable.notify.scheduler.client;

import com.reliable.notify.common.CommonResult;
import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import com.reliable.notify.common.rpc.RpcClientConfiguration;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

/**
 * 调用发送服务。定时服务只在清理这件事上找它：让它删自己名下过期的状态变更日志和 send_outbox 消息
 */
@FeignClient(name = "notify-sender", url = "${notify.clients.sender-url}", configuration = RpcClientConfiguration.class)
public interface NotifySenderClient {

    @PostMapping("/internal/retention/cleanup")
    CommonResult<Boolean> triggerCleanup(@RequestBody RetentionCleanupRequest request);
}
