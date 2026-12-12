package com.reliable.notify.sender.service.quiet;

import com.reliable.notify.common.dal.dataobject.NotifyTemplateDO;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Optional;

/**
 * 夜间屏蔽：屏蔽时段内不发非紧急通知，推迟到时段结束再发。
 *
 * 推迟的做法是把消息留在 outbox 表里（next_retry_at 设成屏蔽结束的时间），到点由转发器投递，
 * 和渠道限流用的是同一个机制。没有用 RocketMQ 的定时消息：定时消息一旦进了 Broker 就查不到也改不了，
 * 留在表里可以通过链路接口看到「这条通知在等什么」
 */
@Component
public class QuietHours {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm");

    @Resource
    private QuietHoursProperties properties;
    @Resource
    private Clock clock;

    /**
     * @return 为空表示现在可以发；否则返回应该推迟到的时间点
     */
    public Optional<LocalDateTime> shouldDefer(NotifyTemplateDO template) {
        // 紧急的通知不受夜间屏蔽影响，例如验证码、安全告警
        if (!properties.isEnabled() || template == null || Boolean.TRUE.equals(template.getUrgent())) {
            return Optional.empty();
        }
        return deferUntil(LocalDateTime.now(clock));
    }

    /**
     * 写进日志和 fail_reason 的说明
     */
    public String reason() {
        return "夜间屏蔽（" + TIME.format(properties.getStart()) + " 到 " + TIME.format(properties.getEnd())
                + " 不发非紧急通知）";
    }

    /**
     * @param now 现在的时间
     * @return 不在屏蔽时段内时为空；否则返回屏蔽结束的时间
     */
    Optional<LocalDateTime> deferUntil(LocalDateTime now) {
        LocalTime start = properties.getStart();
        LocalTime end = properties.getEnd();
        LocalTime current = now.toLocalTime();

        // 时段含开始时间、不含结束时间，也就是 [22:00, 08:00) 这种写法。结束时间比开始时间早，说明时段跨过了午夜
        boolean crossesMidnight = start.isAfter(end);
        boolean inQuietHours = crossesMidnight
                ? !current.isBefore(start) || current.isBefore(end)
                : !current.isBefore(start) && current.isBefore(end);
        if (!inQuietHours) {
            return Optional.empty();
        }

        // 结束时间在哪一天：时段不跨午夜时就是今天。跨午夜时（上面已经确定现在在时段内），
        // 现在不早于开始时间，说明是午夜之前的那一半，要等到明天；否则是午夜之后的那一半，今天就会结束
        LocalDate today = now.toLocalDate();
        LocalDate endDate = start.isAfter(end) && !current.isBefore(start) ? today.plusDays(1) : today;
        LocalDateTime until = endDate.atTime(end);
        return until.isAfter(now) ? Optional.of(until) : Optional.empty();
    }
}
