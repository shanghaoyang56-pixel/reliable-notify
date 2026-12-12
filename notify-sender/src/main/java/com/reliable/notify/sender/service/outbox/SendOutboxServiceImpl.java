package com.reliable.notify.sender.service.outbox;

import com.reliable.notify.common.outbox.OutboxBackoff;
import com.reliable.notify.sender.dal.dataobject.SendOutboxMessageDO;
import com.reliable.notify.sender.dal.mysql.SendOutboxMessageMapper;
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
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 发送服务的转发器要做的那一轮事：把 send_outbox 里 NEW 状态的消息投递到 RocketMQ。
 *
 * 和接入服务的 OutboxServiceImpl 是同一个模式（本地消息表 + FOR UPDATE SKIP LOCKED + 发 MQ + 改成 SENT），
 * 只不过这张表归发送服务。这里转发的都是「重新投递」：被限流或夜间屏蔽推迟的、人工补偿的、SENDING 超时重发的
 */
@Service
@Slf4j
public class SendOutboxServiceImpl implements SendOutboxService {

    @Resource
    private SendOutboxMessageMapper sendOutboxMessageMapper;
    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Value("${notify.send-outbox.batch-size}")
    private int batchSize;
    @Value("${notify.send-outbox.backoff-base-seconds}")
    private int backoffBaseSeconds;
    @Value("${notify.send-outbox.backoff-max-seconds}")
    private int backoffMaxSeconds;

    /**
     * 隔离级别指定成 READ_COMMITTED 的原因和接入服务的转发器一样：可重复读下，认领一批的查询会锁住扫描范围边缘的间隙，
     * 挡住别的连接往这张表里插新行（被推迟的消息要插进来）。读已提交下只锁真正匹配到的行。
     * 对「至少一次」的语义没有影响：认领到的那几行仍然被锁到事务提交，别的实例进不来
     */
    @Override
    @Transactional(rollbackFor = Exception.class, timeout = 30, isolation = Isolation.READ_COMMITTED)
    public int relayBatch() {
        // 1. 认领一批。FOR UPDATE SKIP LOCKED：多个实例各拿各的行
        List<SendOutboxMessageDO> batch = sendOutboxMessageMapper.selectNewBatch(batchSize);

        int sent = 0;
        for (SendOutboxMessageDO message : batch) {
            // 2. 投递到 MQ
            try {
                sendToMq(message);
            } catch (Exception ex) {
                // 3. 投递失败：记一次失败并退避。Broker 大概率整体不可用，所以直接结束本批，不逐条等超时。
                //    这一行仍然是 NEW，到时间了下一轮会重发，消息不会丢
                int backoff = OutboxBackoff.seconds(message.getRetryCount(), backoffBaseSeconds, backoffMaxSeconds);
                sendOutboxMessageMapper.markRetry(message.getId(), backoff);
                log.warn("[relayBatch][send_outbox 投递失败，id: {}，已失败 {} 次，{} 秒后重试。原因: {}]",
                        message.getId(), message.getRetryCount() + 1, backoff, reasonOf(ex));
                break;
            }

            // 4. 标记 SENT
            sendOutboxMessageMapper.markSent(message.getId());
            sent++;
        }
        return sent;
    }

    /**
     * 日志里用的失败原因：取最里层那个异常
     */
    private static String reasonOf(Throwable error) {
        Throwable root = error;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.toString();
    }

    private void sendToMq(SendOutboxMessageDO message) {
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
