package com.reliable.notify.test.cluster;

/** Sentinel 1.8.9 的异常计数按整段时间清零。给一组真实 HTTP 请求留出同一窗口内的执行时间。 */
public final class SentinelTestWindow {
    private SentinelTestWindow() {}

    public static void awaitRoom(long intervalMs, long requiredMs) throws InterruptedException {
        if (requiredMs <= 0 || requiredMs >= intervalMs) {
            throw new IllegalArgumentException("调用预算必须小于统计窗口");
        }
        long remaining = intervalMs - Math.floorMod(System.currentTimeMillis(), intervalMs);
        if (remaining < requiredMs) {
            Thread.sleep(remaining + 20);
        }
    }
}
