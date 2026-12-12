package com.reliable.notify.api.service.outbox;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OutboxBackoffTest {

    @Test
    public void testSecondsDoubleEachTimeAndCapAtMax() {
        // 第 1 次失败等 1 秒，之后 2、4、8、16、32 秒，封顶 30 秒
        assertEquals(1, OutboxBackoff.seconds(0, 1, 30));
        assertEquals(2, OutboxBackoff.seconds(1, 1, 30));
        assertEquals(4, OutboxBackoff.seconds(2, 1, 30));
        assertEquals(8, OutboxBackoff.seconds(3, 1, 30));
        assertEquals(16, OutboxBackoff.seconds(4, 1, 30));
        assertEquals(30, OutboxBackoff.seconds(5, 1, 30));
        assertEquals(30, OutboxBackoff.seconds(50, 1, 30));
    }

    @Test
    public void testSecondsRespectBaseSeconds() {
        assertEquals(5, OutboxBackoff.seconds(0, 5, 30));
        assertEquals(10, OutboxBackoff.seconds(1, 5, 30));
        assertEquals(20, OutboxBackoff.seconds(2, 5, 30));
        assertEquals(30, OutboxBackoff.seconds(3, 5, 30));
    }

    @Test
    public void testSecondsNeverBelowBaseAndNeverOverflow() {
        // max 比 base 还小时，至少等 base：不能算出 0 或负数让转发器空转
        assertEquals(5, OutboxBackoff.seconds(0, 5, 1));
        // 失败次数非常大时，位移不能溢出成负数
        assertEquals(30, OutboxBackoff.seconds(Integer.MAX_VALUE, 1, 30));
        // 异常入参按 0 处理
        assertEquals(1, OutboxBackoff.seconds(-1, 1, 30));
    }
}
