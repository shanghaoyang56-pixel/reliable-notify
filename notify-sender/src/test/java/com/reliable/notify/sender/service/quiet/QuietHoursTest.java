package com.reliable.notify.sender.service.quiet;

import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 夜间屏蔽的时间判断。用固定的时间点逐个验证，不用等到晚上才跑用例
 */
class QuietHoursTest {

    /**
     * 应用的时区。固定时钟按这个时区换算成「几点」
     */
    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");

    private QuietHoursProperties properties;
    private QuietHours quietHours;

    @BeforeEach
    void setUp() {
        properties = new QuietHoursProperties();
        quietHours = new QuietHours();
        ReflectionTestUtils.setField(quietHours, "properties", properties);
    }

    // ====================================
    // 跨过午夜的时段：默认的 22:00 到 08:00
    // ====================================

    @Test
    void testEveningDefersToNextMorning() {
        // 开始时间这一刻算在时段内
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-10T22:00")));
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-10T23:30")));
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-10T23:59:59")));
    }

    @Test
    void testAfterMidnightDefersToSameMorning() {
        // 午夜之后的那一半：结束时间是当天早上，不是第二天
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-11T00:00")));
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-11T02:00")));
        assertEquals(Optional.of(time("2026-12-11T08:00")), quietHours.deferUntil(time("2026-12-11T07:59:59")));
    }

    @Test
    void testDaytimeIsNotDeferred() {
        for (String moment : List.of("2026-12-10T08:00", "2026-12-10T12:00", "2026-12-10T21:59:59")) {
            assertTrue(quietHours.deferUntil(time(moment)).isEmpty(), moment + " 不在屏蔽时段内，不应该推迟");
        }
    }

    // ====================================
    // 其他形状的时段
    // ====================================

    @Test
    void testWindowNotCrossingMidnightEndsToday() {
        properties.setStart(LocalTime.of(12, 0));
        properties.setEnd(LocalTime.of(13, 0));

        // 不跨午夜的时段，结束时间就在当天
        assertEquals(Optional.of(time("2026-12-10T13:00")), quietHours.deferUntil(time("2026-12-10T12:30")));
        assertTrue(quietHours.deferUntil(time("2026-12-10T11:59")).isEmpty());
        // 结束时间这一刻已经不在时段内
        assertTrue(quietHours.deferUntil(time("2026-12-10T13:00")).isEmpty());
    }

    @Test
    void testEmptyWindowNeverDefers() {
        // 开始和结束相同等于空时段（管理接口会拒绝这种配置，这里是保险）
        properties.setStart(LocalTime.of(8, 0));
        properties.setEnd(LocalTime.of(8, 0));
        for (String moment : List.of("2026-12-10T08:00", "2026-12-10T23:00", "2026-12-11T03:00")) {
            assertTrue(quietHours.deferUntil(time(moment)).isEmpty(), moment);
        }
    }

    // ====================================
    // 开关和紧急标记
    // ====================================

    @Test
    void testDisabledNeverDefers() {
        setClock("2026-12-10T23:00:00");
        properties.setEnabled(false);
        assertTrue(quietHours.shouldDefer(template(false)).isEmpty());
    }

    @Test
    void testUrgentTemplateIsNotDeferred() {
        setClock("2026-12-10T23:00:00");
        assertTrue(quietHours.shouldDefer(template(false)).isPresent(), "不紧急的通知在屏蔽时段内应该被推迟");
        // 验证码、安全告警这一类通知不能等到早上
        assertTrue(quietHours.shouldDefer(template(true)).isEmpty(), "紧急通知不应该被推迟");
    }

    @Test
    void testMissingTemplateIsNotDeferred() {
        // 模板被删掉了：不推迟，让它按原来的流程走（会被标成 FAILED，原因写明模板不存在）
        setClock("2026-12-10T23:00:00");
        assertTrue(quietHours.shouldDefer(null).isEmpty());
    }

    @Test
    void testReasonMentionsTheWindow() {
        assertEquals("夜间屏蔽（22:00 到 08:00 不发非紧急通知）", quietHours.reason());
    }

    // ====================================
    // 辅助方法
    // ====================================

    private static LocalDateTime time(String text) {
        return LocalDateTime.parse(text);
    }

    private static NotifyTemplateDO template(boolean urgent) {
        NotifyTemplateDO template = new NotifyTemplateDO();
        template.setCode("T");
        template.setUrgent(urgent);
        return template;
    }

    /**
     * 把「现在」固定成北京时间。参数是北京时间的时间点
     */
    private void setClock(String beijingTime) {
        Instant instant = LocalDateTime.parse(beijingTime).atZone(ZONE).toInstant();
        ReflectionTestUtils.setField(quietHours, "clock", Clock.fixed(instant, ZONE));
    }
}
