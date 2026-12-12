package com.reliable.notify.sender.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class ResilientRocketMQConsumerTest {

    /**
     * @return 一个已经等到的消费者；超时返回 null
     */
    private static ResilientRocketMQConsumer awaitRunning(ResilientRocketMQConsumer lifecycle) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (lifecycle.isRunning()) {
                return lifecycle;
            }
            Thread.sleep(10);
        }
        return null;
    }

    @Test
    void testStartDoesNotBlockOrThrowWhenNameServerIsDown() throws Exception {
        DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);
        // NameServer 一直连不上
        doThrow(new RuntimeException("connect to 127.0.0.1:9876 failed")).when(consumer).start();
        // 重试间隔很短，方便测试
        ResilientRocketMQConsumer lifecycle = new ResilientRocketMQConsumer("it_group", () -> consumer, 1);

        // start() 立刻返回、不抛异常：应用启动不会被 MQ 阻塞
        assertDoesNotThrow(lifecycle::start);
        assertFalse(lifecycle.isRunning());
        // 给后台线程一点时间，至少已经尝试过一次
        verify(consumer, org.mockito.Mockito.timeout(5000).atLeastOnce()).start();

        // 应用关闭：后台线程不再重试
        lifecycle.stop();
        long attempts = org.mockito.Mockito.mockingDetails(consumer).getInvocations().size();
        Thread.sleep(1500);
        lifecycle.stop();
        assertTrue(org.mockito.Mockito.mockingDetails(consumer).getInvocations().size() <= attempts + 1);
    }

    @Test
    void testRetriesUntilNameServerIsReachable() throws Exception {
        DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);
        // 前两次连不上，第三次成功
        doThrow(new RuntimeException("connect failed")).doThrow(new RuntimeException("connect failed"))
                .doNothing().when(consumer).start();
        ResilientRocketMQConsumer lifecycle = new ResilientRocketMQConsumer("it_group", () -> consumer, 1);

        lifecycle.start();

        // MQ 恢复后自己连上了
        assertTrue(awaitRunning(lifecycle) != null, "重试几次之后消费者应该启动成功");
        verify(consumer, org.mockito.Mockito.times(3)).start();

        lifecycle.stop();
        assertFalse(lifecycle.isRunning());
        verify(consumer).shutdown();
    }

    @Test
    void testStopsWorkingConsumerOnShutdown() throws Exception {        DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);
        doNothing().when(consumer).start();
        ResilientRocketMQConsumer lifecycle = new ResilientRocketMQConsumer("it_group", () -> consumer, 1);

        lifecycle.start();
        assertTrue(awaitRunning(lifecycle) != null);

        lifecycle.stop();
        lifecycle.stop();

        // 重复 stop 是安全的，消费者只关闭一次
        verify(consumer).shutdown();
    }

    @Test
    void testStartAfterStopIsIgnored() throws Exception {
        DefaultMQPushConsumer consumer = mock(DefaultMQPushConsumer.class);
        doNothing().when(consumer).start();
        ResilientRocketMQConsumer lifecycle = new ResilientRocketMQConsumer("it_group", () -> consumer, 1);

        lifecycle.stop();
        lifecycle.start();

        assertFalse(lifecycle.isRunning());
        verify(consumer, org.mockito.Mockito.never()).start();
    }
}
