package com.reliable.notify.e2e;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

/** 仅用于隔离的本地 Compose 环境，所有短信均由 mock 渠道接收。 */
@EnabledIfSystemProperty(named = "compose", matches = "true")
@EnabledIfSystemProperty(named = "load", matches = "true")
class ConcurrentSmsComposeTest extends ComposeTestBase {
    private static final int CLIENTS = 64;
    private static final int COUNT = 1400;

    @org.junit.jupiter.api.RepeatedTest(3)
    @EnabledIfSystemProperty(named = "benchmark", matches = "true")
    void repeatedBurst() throws Exception {
        burst();
    }

    @Test
    void burst() throws Exception {
        setRateLimit(false, 20);
        try {
            runBurst(false);
        } finally {
            setRateLimit(true, 20);
        }
    }

    @Test
    void paced() throws Exception {
        setRateLimit(true, 20);
        runBurst(true);
    }

    private void runBurst(boolean limited) throws Exception {
        var target = api();
        int warmup = requestIds.size();
        var pool = Executors.newFixedThreadPool(CLIENTS);
        var ready = new CountDownLatch(CLIENTS);
        var start = new CountDownLatch(1);
        long[] times = new long[COUNT];
        int base = ThreadLocalRandom.current().nextInt(10000000, 99998000);
        List<Future<?>> calls = new ArrayList<>();
        long begin;
        long accepted;
        try {
            for (int i = 0; i < COUNT; i++) {
                int index = i;
                calls.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    long t = System.nanoTime();
                    postSend(target, "load", SMS_TEMPLATE, List.of("137" + (base + index)), PARAMS);
                    times[index] = System.nanoTime() - t;
                    return null;
                }));
            }
            assertTrue(ready.await(30, TimeUnit.SECONDS));
            begin = System.nanoTime();
            start.countDown();
            for (var call : calls) {
                call.get(120, TimeUnit.SECONDS);
            }
            accepted = System.nanoTime();
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(65, TimeUnit.SECONDS);
        }
        var batch = List.copyOf(requestIds.subList(warmup, requestIds.size()));
        assertEquals(COUNT, new HashSet<>(batch).size());
        await(() -> mockSmsCounts().size() >= COUNT, Duration.ofMinutes(5),
                () -> "delivered=" + mockSmsCounts().size());
        long end = System.nanoTime();
        Arrays.sort(times);
        System.out.printf(Locale.ROOT,
                "[burst] limited=%s clients=%d n=%d qps=%.2f p50Ms=%.2f p95Ms=%.2f p99Ms=%.2f deliverySeconds=%.3f%n",
                limited, CLIENTS, COUNT, COUNT * 1e9 / (accepted - begin),
                times[COUNT / 2 - 1] / 1e6, times[COUNT * 95 / 100 - 1] / 1e6,
                times[COUNT * 99 / 100 - 1] / 1e6, (end - begin) / 1e9);
        await(() -> db.successfulSmsRequests(batch) == COUNT, Duration.ofSeconds(60),
                () -> "未全部成功落库，成功请求数=" + db.successfulSmsRequests(batch));
        assertEquals(COUNT, db.countOutbox(batch, "SENT"));
        var counts = mockSmsCounts();
        assertEquals(COUNT, counts.size());
        for (int i = 0; i < COUNT; i++) {
            assertEquals(1, counts.get("137" + (base + i)));
        }
    }
}
