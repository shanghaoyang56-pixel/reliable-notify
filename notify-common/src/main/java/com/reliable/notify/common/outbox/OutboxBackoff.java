package com.reliable.notify.common.outbox;

/**
 * 本地消息表投递失败后的退避时间计算。
 * 接入服务的 outbox_message 和发送服务的 send_outbox 各有一个转发器，用的是同一个算法，所以放在两个服务共用的地方
 */
public final class OutboxBackoff {

    private OutboxBackoff() {
    }

    /**
     * @param retryCount   这一行的 retry_count，也就是本次失败之前已经失败的次数
     * @param baseSeconds  第一次失败后等待的秒数
     * @param maxSeconds   等待时间的上限
     * @return 距离下一次重试的秒数：base、base*2、base*4 ... 封顶 maxSeconds
     */
    public static int seconds(int retryCount, int baseSeconds, int maxSeconds) {
        // 位移量封顶 30：失败次数很大时不再翻倍，也避免位移溢出
        int shift = Math.min(Math.max(retryCount, 0), 30);
        return (int) Math.min((long) baseSeconds << shift, Math.max(maxSeconds, baseSeconds));
    }
}
