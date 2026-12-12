package com.reliable.notify.common.cleanup;

import com.reliable.notify.common.rpc.RetentionCleanupRequest;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 清理执行者的单元测试：每批删多少、什么时候停、批与批之间停不停、触发之后在后台跑且不重复开始。
 * 不依赖数据库，「删一批」用一个假的动作代替；每一批里的 SQL 在真实 MySQL 上删得对不对，
 * 见接入服务的 OutboxRetentionCleanupTest 和发送服务的 SendRetentionCleanupTest
 *
 * 这几个用例里关于分批、停顿的部分原来在定时服务的 RetentionCleanupServiceImplTest 里，
 * 清理逻辑搬到各个服务之后跟着搬了过来
 */
class RetentionCleanupWorkerTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 11, 3, 30);
    private static final RetentionCleanupRequest REQUEST = new RetentionCleanupRequest(NOW, 1000, 1000, 0);

    // ====================================
    // 分批
    // ====================================

    @Test
    void testDeletesInBatchesUntilABatchIsNotFull() throws Exception {
        // 第一张表三批才删完，最后一批没删满；第二张表一批就删完了
        AtomicInteger calls = new AtomicInteger();
        RetentionCleanupWorker.Table first = new RetentionCleanupWorker.Table("first", (cutoff, batchSize) -> {
            assertEquals(NOW, cutoff, "截止时间原样传给每一批");
            assertEquals(1000, batchSize);
            int call = calls.incrementAndGet();
            if (call <= 2) {
                return 1000;
            }
            if (call == 3) {
                return 500;
            }
            // 最后一批没删满，就知道已经删完，不应该再多查一次
            throw new AssertionError("最后一批没删满，不应该再多查一次");
        });
        RetentionCleanupWorker.Table second = new RetentionCleanupWorker.Table("second", (cutoff, batchSize) -> 200);

        RetentionCleanupWorker.Report report = new RetentionCleanupWorker("测试", List.of(first, second)).cleanup(REQUEST);

        assertEquals(List.of(new RetentionCleanupWorker.TableResult("first", 2500, 3),
                new RetentionCleanupWorker.TableResult("second", 200, 1)), report.tables());
        assertEquals(2700, report.deleted());
        assertEquals(NOW, report.cutoff());
        assertEquals(3, calls.get());
    }

    @Test
    void testNothingToDeleteDoesNotCountAsABatch() throws Exception {
        RetentionCleanupWorker worker = new RetentionCleanupWorker("测试", List.of(
                new RetentionCleanupWorker.Table("t", (cutoff, batchSize) -> 0)));

        RetentionCleanupWorker.Report report = worker.cleanup(REQUEST);

        assertEquals(new RetentionCleanupWorker.TableResult("t", 0, 0), report.tables().get(0));
        assertEquals(0, report.deleted());
    }

    @Test
    void testStopsAfterMaxBatchesAndLeavesTheRestToTheNextRun() throws Exception {
        // 每一批都删满，光看批次的结果看不出什么时候删完，只能靠「最多删多少批」停下来
        AtomicInteger calls = new AtomicInteger();
        RetentionCleanupWorker worker = new RetentionCleanupWorker("测试", List.of(
                new RetentionCleanupWorker.Table("t", (cutoff, batchSize) -> {
                    calls.incrementAndGet();
                    return 10;
                })));

        RetentionCleanupWorker.Report report = worker.cleanup(new RetentionCleanupRequest(NOW, 10, 3, 0));

        assertEquals(30, report.deleted(), "10 条一批，删了 3 批");
        assertEquals(3, report.tables().get(0).batches(), "到上限就停，剩下的留到下一轮");
        assertEquals(3, calls.get());
    }

    @Test
    void testPausesBetweenBatchesButNotAfterTheLastOne() throws Exception {
        // 记下每一批开始的时间。批与批之间至少隔了配置的停顿时间；最后一批没删满之后的那一次查询之前也要停顿
        List<Long> startedAt = new CopyOnWriteArrayList<>();
        RetentionCleanupWorker.Table table = new RetentionCleanupWorker.Table("t", (cutoff, batchSize) -> {
            startedAt.add(System.nanoTime());
            return startedAt.size() <= 2 ? 1000 : 500;
        });

        new RetentionCleanupWorker("测试", List.of(table)).cleanup(new RetentionCleanupRequest(NOW, 1000, 1000, 200));

        assertEquals(3, startedAt.size());
        for (int i = 1; i < startedAt.size(); i++) {
            long gapMillis = TimeUnit.NANOSECONDS.toMillis(startedAt.get(i) - startedAt.get(i - 1));
            // 线程睡眠只会睡过头，不会睡不够，所以「至少 200 毫秒」是确定的
            assertTrue(gapMillis >= 200, "第 " + i + " 批和前一批之间应该停顿至少 200 毫秒，实际 " + gapMillis + " 毫秒");
        }
    }

    @Test
    void testNoPauseWhenIntervalIsZero() throws Exception {
        List<Long> startedAt = new CopyOnWriteArrayList<>();
        RetentionCleanupWorker.Table table = new RetentionCleanupWorker.Table("t", (cutoff, batchSize) -> {
            startedAt.add(System.nanoTime());
            return startedAt.size() == 1 ? 1000 : 0;
        });

        new RetentionCleanupWorker("测试", List.of(table)).cleanup(new RetentionCleanupRequest(NOW, 1000, 1000, 0));

        assertEquals(2, startedAt.size());
        long gapMillis = TimeUnit.NANOSECONDS.toMillis(startedAt.get(1) - startedAt.get(0));
        assertTrue(gapMillis < 150, "配置成不停顿，两批之间不该等，实际 " + gapMillis + " 毫秒");
    }

    @Test
    void testAnInterruptedPauseStopsTheRound() {
        // 应用要关了：正在批间停顿时被中断。异常抛出去，剩下的留到下一轮
        RetentionCleanupWorker.Table table = new RetentionCleanupWorker.Table("t", (cutoff, batchSize) -> 1000);
        Thread current = Thread.currentThread();
        Thread interrupter = new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException ignored) {
                return;
            }
            current.interrupt();
        });
        interrupter.start();
        try {
            assertThrows(InterruptedException.class, () -> new RetentionCleanupWorker("测试", List.of(table))
                    .cleanup(new RetentionCleanupRequest(NOW, 1000, 1000, 60_000)));
        } finally {
            // 清掉中断标记，不影响后面的用例
            Thread.interrupted();
            interrupter.interrupt();
        }
    }

    // ====================================
    // 异步触发
    // ====================================

    @Test
    void testTriggerReturnsImmediatelyAndRunsInTheBackgroundOnlyOnceAtATime() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch letItFinish = new CountDownLatch(1);
        AtomicInteger rounds = new AtomicInteger();
        RetentionCleanupWorker worker = new RetentionCleanupWorker("测试", List.of(new RetentionCleanupWorker.Table(
                "t", (cutoff, batchSize) -> {
            rounds.incrementAndGet();
            started.countDown();
            try {
                letItFinish.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return 0;
        })));
        try {
            assertFalse(worker.isRunning());
            long begin = System.nanoTime();
            assertTrue(worker.trigger(REQUEST), "接下了这一轮");
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin) < 1000, "触发只是把任务交出去，不该等着删完");
            assertTrue(started.await(30, TimeUnit.SECONDS), "清理应该在后台线程里开始");
            assertTrue(worker.isRunning());

            // 上一轮还没跑完：不重复触发，也不排队
            assertFalse(worker.trigger(REQUEST));
            assertEquals(1, rounds.get());

            letItFinish.countDown();
            awaitIdle(worker);
            assertFalse(worker.isRunning());

            // 结束之后又可以触发下一轮
            assertTrue(worker.trigger(REQUEST));
            awaitIdle(worker);
            assertEquals(2, rounds.get());
        } finally {
            letItFinish.countDown();
            worker.shutdown();
        }
        // 关闭之后不再接受触发：定时服务那边会得到一个失败，不会以为已经接下了
        assertThrows(RuntimeException.class, () -> worker.trigger(REQUEST));
    }

    @Test
    void testAFailureInOneRoundDoesNotStopTheNextOne() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        RetentionCleanupWorker worker = new RetentionCleanupWorker("测试", List.of(new RetentionCleanupWorker.Table(
                "t", (cutoff, batchSize) -> {
            // 第一次抛异常，第二次正常
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("数据库连不上");
            }
            return 0;
        })));
        try {
            assertTrue(worker.trigger(REQUEST));
            awaitIdle(worker);
            // 后台任务里出了异常不能让它悄悄死掉：状态要复位，下一轮照常
            assertTrue(worker.trigger(REQUEST));
            awaitIdle(worker);
            assertEquals(2, attempts.get());
        } finally {
            worker.shutdown();
        }
    }

    private static void awaitIdle(RetentionCleanupWorker worker) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (worker.isRunning()) {
            if (System.nanoTime() > deadline) {
                fail("后台的清理 30 秒内没有结束");
            }
            Thread.sleep(20);
        }
    }
}
