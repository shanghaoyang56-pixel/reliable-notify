package com.reliable.notify.framework.fault;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 故障注入器。开关在 application.yml 的 notify.fault 下，只在测试里打开，平时保持 false
 */
@Slf4j
@Component
public class FaultInjector {

    private final boolean beforeTxCommit;
    private final boolean afterSendBeforeMark;
    private final boolean haltAfterTxCommit;

    public FaultInjector(
            @Value("${notify.fault.before-tx-commit:false}") boolean beforeTxCommit,
            @Value("${notify.fault.after-send-before-mark:false}") boolean afterSendBeforeMark,
            @Value("${notify.fault.halt-after-tx-commit:false}") boolean haltAfterTxCommit) {
        this.beforeTxCommit = beforeTxCommit;
        this.afterSendBeforeMark = afterSendBeforeMark;
        this.haltAfterTxCommit = haltAfterTxCommit;
    }

    /**
     * 代码走到某个故障点时调用。对应的开关打开就制造故障，没打开什么都不做
     */
    public void check(FaultPoint point) {
        switch (point) {
            case BEFORE_TX_COMMIT -> {
                if (beforeTxCommit) {
                    throw new IllegalStateException("故障注入：" + point);
                }
            }
            case AFTER_SEND_BEFORE_MARK -> {
                if (afterSendBeforeMark) {
                    throw new IllegalStateException("故障注入：" + point);
                }
            }
            case AFTER_TX_COMMIT -> haltAfterCommit();
        }
    }

    /**
     * 让进程立刻退出：不执行关闭钩子、不释放资源，效果和 kill -9 一样。
     *
     * 只能在事务提交之后调用。在事务里调用的话，进程没了但事务没有提交，刚写的数据会回滚，
     * 那测出来的就是「回滚」而不是「写库之后崩溃」
     */
    private void haltAfterCommit() {
        if (haltAfterTxCommit) {
            log.warn("[haltAfterCommit][故障注入：事务已提交，进程立刻退出]");
            Runtime.getRuntime().halt(70);
        }
    }
}
