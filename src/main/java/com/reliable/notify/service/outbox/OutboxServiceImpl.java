package com.reliable.notify.service.outbox;

import com.reliable.notify.dal.dataobject.OutboxMessageDO;
import com.reliable.notify.dal.mysql.OutboxMessageMapper;
import com.reliable.notify.framework.fault.FaultInjector;
import com.reliable.notify.framework.fault.FaultPoint;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@Slf4j
public class OutboxServiceImpl implements OutboxService {

    @Resource
    private OutboxMessageMapper outboxMessageMapper;
    @Resource
    private RocketMQTemplate rocketMQTemplate;
    @Resource
    private FaultInjector faultInjector;

    @Value("${notify.outbox.batch-size}")
    private int batchSize;
    @Value("${notify.outbox.backoff-base-seconds}")
    private int backoffBaseSeconds;
    @Value("${notify.outbox.backoff-max-seconds}")
    private int backoffMaxSeconds;

    @Override
    @Transactional(rollbackFor = Exception.class, timeout = 30)
    public int relayBatch() {
        // 1. 认领一批。FOR UPDATE SKIP LOCKED：多个实例各拿各的行，谁也不会卡在别人正在处理的行上。
        //    这些行锁会一直持有到本方法的事务提交，所以别的实例不可能把同一行再发一遍
        List<OutboxMessageDO> batch = outboxMessageMapper.selectNewBatch(batchSize);

        int sent = 0;
        for (OutboxMessageDO message : batch) {
            // 2. 投递到 MQ
            try {
                sendToMq(message);
            } catch (Exception ex) {
                // 3. 投递失败：记一次失败并退避。Broker 大概率整体不可用，所以直接结束本批，不逐条等超时。
                //    MQ 不可用是会反复出现的状况，日志只留一行原因，不打整段堆栈（rocketmq-spring 自己已经打过一段了）
                int backoff = OutboxBackoff.seconds(message.getRetryCount(), backoffBaseSeconds, backoffMaxSeconds);
                outboxMessageMapper.markRetry(message.getId(), backoff);
                log.warn("[relayBatch][投递失败，outboxId: {}，已失败 {} 次，{} 秒后重试。原因: {}]",
                        message.getId(), message.getRetryCount() + 1, backoff, reasonOf(ex));
                break;
            }

            // 故障注入点：模拟「MQ 已发成功，但还没来得及改成 SENT」时进程崩溃。
            // 异常会一路抛出去让事务回滚，这一行仍然是 NEW，下一轮会被重发，所以整体语义是「至少一次」
            faultInjector.check(FaultPoint.AFTER_SEND_BEFORE_MARK);

            // 4. 标记 SENT
            outboxMessageMapper.markSent(message.getId());
            sent++;
        }
        return sent;
    }

    /**
     * 日志里用的失败原因：取最里层那个异常，例如 RemotingConnectException: connect to null failed
     */
    private static String reasonOf(Throwable error) {
        Throwable root = error;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.toString();
    }

    private void sendToMq(OutboxMessageDO message) {
        // KEYS 设成 requestId：运维可以用它按 key 在 RocketMQ 里查这条消息
        Message<String> mqMessage = MessageBuilder.withPayload(message.getPayload())
                .setHeader(RocketMQHeaders.KEYS, message.getRequestId())
                .build();
        SendResult result = rocketMQTemplate.syncSend(message.getTopic(), mqMessage);
        if (result.getSendStatus() != SendStatus.SEND_OK) {
            throw new IllegalStateException("MQ 发送状态异常：" + result.getSendStatus());
        }
    }
}
