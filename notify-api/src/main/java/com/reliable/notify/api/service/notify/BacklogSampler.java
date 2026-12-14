package com.reliable.notify.api.service.notify;

import com.reliable.notify.api.client.NotifySenderClient;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@ConditionalOnProperty(name = "notify.guard.sample", matchIfMissing = true)
public class BacklogSampler {
    @Resource private BacklogGuard guard;
    @Resource private JdbcTemplate jdbc;
    @Resource private RocketMQTemplate rocketMQTemplate;
    @Resource private NotifySenderClient sender;
    @Value("${notify.topic}") private String topic;
    @Value("${notify.consumer-group:notify_consumer_group}") private String group;

    // 三路独立运行，Broker 超时不能阻塞本地积压检测或 Outbox 转发。
    private final java.util.concurrent.ScheduledExecutorService workers =
            Executors.newScheduledThreadPool(3, task -> {
                Thread thread = new Thread(task, "backlog-sampler");
                thread.setDaemon(true);
                return thread;
            });

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        poll("api", guard.outbox, () -> jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_message WHERE status='NEW'", Long.class));
        poll("sender", guard.sender, () -> sender.readyBacklog().getData());
        poll("mq", guard.mq, this::lag);
    }

    private void poll(String name, BacklogGuard.Signal signal, Callable<Long> read) {
        workers.scheduleWithFixedDelay(() -> {
            try {
                Long value = read.call();
                if (value != null && value >= 0) signal.update(value);
            } catch (Exception ex) {
                log.debug("积压采样失败 source={} reason={}", name, ex.toString());
            }
        }, 0, 5, TimeUnit.SECONDS);
    }

    private long lag() throws Exception {
        var producer = rocketMQTemplate.getProducer();
        var queues = producer.fetchPublishMessageQueues(topic);
        if (queues.isEmpty()) return -1;
        var client = producer.getDefaultMQProducerImpl().getMqClientFactory();
        var brokers = new HashSet<String>();
        long pending = 0;
        for (var queue : queues) {
            if (!brokers.add(queue.getBrokerName())) continue;
            String address = client.findBrokerAddressInPublish(queue.getBrokerName());
            if (address == null) return -1;
            var stats = client.getMQClientAPIImpl().getConsumeStats(address, group, topic, 2000L);
            if (stats.getOffsetTable().isEmpty()) return -1;
            for (var entry : stats.getOffsetTable().entrySet()) {
                if (!topic.equals(entry.getKey().getTopic())) continue;
                var offset = entry.getValue();
                pending += Math.max(0, offset.getBrokerOffset() - offset.getConsumerOffset());
            }
        }
        return pending;
    }

    @PreDestroy
    public void stop() {
        workers.shutdownNow();
    }
}
