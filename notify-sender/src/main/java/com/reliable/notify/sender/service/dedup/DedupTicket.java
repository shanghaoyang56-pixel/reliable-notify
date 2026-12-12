package com.reliable.notify.sender.service.dedup;

/**
 * 频次去重的结果：这次发送有没有被放行，以及占到的名额怎么归还
 */
public final class DedupTicket {

    private final boolean allowed;
    private final String reason;

    /**
     * 归还名额的动作。只有「真的在 Redis 里占了名额」的票才带有它
     */
    private Runnable releaser;

    private DedupTicket(boolean allowed, String reason, Runnable releaser) {
        this.allowed = allowed;
        this.reason = reason;
        this.releaser = releaser;
    }

    /**
     * 没有频次规则，或者 Redis 不可用：直接放行，没有名额需要归还
     */
    public static DedupTicket pass() {
        return new DedupTicket(true, "", null);
    }

    /**
     * 超过了频次上限，不能发
     */
    public static DedupTicket block(String reason) {
        return new DedupTicket(false, reason, null);
    }

    /**
     * 放行，并且在 Redis 里占了一个名额
     *
     * @param releaser 归还名额的动作
     */
    public static DedupTicket reserved(Runnable releaser) {
        return new DedupTicket(true, "", releaser);
    }

    public boolean allowed() {
        return allowed;
    }

    /**
     * @return 没有放行的原因；放行时为空串
     */
    public String reason() {
        return reason;
    }

    /**
     * 归还名额。没占过名额的票调用它没有任何效果；归还过一次之后再调用也没有效果
     */
    public void release() {
        if (releaser != null) {
            Runnable release = releaser;
            releaser = null;
            release.run();
        }
    }
}
