package com.reliable.notify.framework.fault;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 故障注入器。开关在 application.yml 的 notify.fault 下，只在测试里打开，平时保持 false
 */
@Component
public class FaultInjector {

    private final boolean beforeTxCommit;
    private final boolean afterSendBeforeMark;

    public FaultInjector(
            @Value("${notify.fault.before-tx-commit:false}") boolean beforeTxCommit,
            @Value("${notify.fault.after-send-before-mark:false}") boolean afterSendBeforeMark) {
        this.beforeTxCommit = beforeTxCommit;
        this.afterSendBeforeMark = afterSendBeforeMark;
    }

    /**
     * 代码走到某个故障点时调用。对应的开关打开就抛异常，没打开什么都不做
     */
    public void check(FaultPoint point) {
        boolean enabled = switch (point) {
            case BEFORE_TX_COMMIT -> beforeTxCommit;
            case AFTER_SEND_BEFORE_MARK -> afterSendBeforeMark;
        };
        if (enabled) {
            throw new IllegalStateException("故障注入：" + point);
        }
    }
}
