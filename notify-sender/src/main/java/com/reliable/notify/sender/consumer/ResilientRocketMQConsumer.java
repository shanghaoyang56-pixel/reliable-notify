package com.reliable.notify.sender.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 一个「启动失败不拖垮应用」的 RocketMQ 推送消费者。
 *
 * 不直接用 rocketmq-spring 的 @RocketMQMessageListener，原因是它会在应用启动线程里同步启动消费者：
 * DefaultMQPushConsumer.start() 要去 NameServer 拉路由，连不上就抛异常，整个应用都起不来。
 * 对这个服务来说不能接受：MQ 不可用时，只依赖 MySQL 的提交接口应该照常启动、照常落库，
 * 等 MQ 恢复后转发器和消费者再自己连上。
 *
 * 所以这里把启动放到后台线程里：失败就隔一段时间重试，直到成功。应用启动完全不被 MQ 阻塞。
 * 消费者本身（订阅哪个 Topic、怎么处理消息）由 RocketMQConsumerConfig 组装好传进来
 */
@Slf4j
public class ResilientRocketMQConsumer implements SmartLifecycle {

    private final String name;
    private final Supplier<DefaultMQPushConsumer> consumerFactory;
    private final long retryIntervalSeconds;

    private volatile boolean running;
    private volatile boolean stopped;
    private DefaultMQPushConsumer consumer;
    private ScheduledExecutorService scheduler;

    /**
     * @param name                 消费组名，只用于日志
     * @param consumerFactory      每次尝试启动时创建一个新的消费者
     * @param retryIntervalSeconds 启动失败后隔多久重试
     */
    public ResilientRocketMQConsumer(String name, Supplier<DefaultMQPushConsumer> consumerFactory,
                                     long retryIntervalSeconds) {
        this.name = name;
        this.consumerFactory = consumerFactory;
        this.retryIntervalSeconds = retryIntervalSeconds;
    }

    /**
     * Spring 在应用启动的最后阶段调用。这里不做真正的启动，把任务交给后台线程后立刻返回
     */
    @Override
    public void start() {
        if (running || stopped) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "mq-consumer-" + name);
            // 守护线程：应用关闭时不会因为还在等重试而退不出去
            thread.setDaemon(true);
            return thread;
        });
        scheduler.execute(this::tryStart);
    }

    private void tryStart() {
        if (stopped) {
            return;
        }
        try {
            consumer = consumerFactory.get();
            consumer.start();
            running = true;
            log.info("[tryStart][消费者 {} 已启动]", name);
            if (stopped) {
                // 启动的过程中应用被关闭了
                consumer.shutdown();
            }
        } catch (Exception ex) {
            // NameServer 连不上是会反复出现的状况，日志只留一行原因，不打整段堆栈
            log.warn("[tryStart][消费者 {} 启动失败，{} 秒后重试。通常是 NameServer 暂时连不上。原因: {}]",
                    name, retryIntervalSeconds, ex.toString());
            if (!stopped) {
                scheduler.schedule(this::tryStart, retryIntervalSeconds, TimeUnit.SECONDS);
            }
        }
    }

    @Override
    public void stop() {
        stopped = true;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (running && consumer != null) {
            consumer.shutdown();
            running = false;
            log.info("[stop][消费者 {} 已关闭]", name);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
