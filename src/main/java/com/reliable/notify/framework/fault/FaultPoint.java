package com.reliable.notify.framework.fault;

/**
 * 故障注入点：用来在测试里故意制造「进程在两步之间挂掉」的场景
 */
public enum FaultPoint {

    /**
     * 写完 notify_request 和 outbox_message、事务提交前。验证两张表一起回滚
     */
    BEFORE_TX_COMMIT,

    /**
     * MQ 已发送成功、outbox 还没改成 SENT。验证这种情况下消息会被重发（至少一次）
     */
    AFTER_SEND_BEFORE_MARK,

    /**
     * 写完 notify_request 和 outbox_message、事务提交之后。打开对应的开关后进程会立刻退出，
     * 用来验证「写完库、转发器还没来得及投递，进程就被杀了」时消息不丢
     */
    AFTER_TX_COMMIT
}
