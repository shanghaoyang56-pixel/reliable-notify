package com.reliable.notify.api.service.notify;

import com.reliable.notify.common.ErrorCode;
import com.reliable.notify.common.ServiceException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class BacklogGuard {
    record Sample(long count, long at, boolean blocked) {}

    final class Signal {
        private volatile Sample last;

        Signal(String name, MeterRegistry registry) {
            registry.gauge("notify.backlog.messages", List.of(io.micrometer.core.instrument.Tag.of("source", name)),
                    this, s -> s.fresh() ? s.last.count() : Double.NaN);
            registry.gauge("notify.backlog.fresh", List.of(io.micrometer.core.instrument.Tag.of("source", name)),
                    this, s -> s.fresh() ? 1 : 0);
        }

        void update(long count) {
            boolean block = count >= high || (count > low && fresh() && last.blocked());
            last = new Sample(count, clock.monotonicTime(), block);
        }

        boolean fresh() {
            Sample sample = last;
            return sample != null && clock.monotonicTime() - sample.at() < TimeUnit.SECONDS.toNanos(45);
        }

        boolean blocked() {
            return fresh() && last.blocked();
        }
    }

    final Signal outbox, mq, sender;
    private final io.micrometer.core.instrument.Clock clock;
    private final boolean enabled;
    private final long high, low;
    private final Counter rejected;

    public BacklogGuard(MeterRegistry registry, @Value("${notify.guard.enabled:true}") boolean enabled,
                        @Value("${notify.guard.high:10000}") long high,
                        @Value("${notify.guard.low:5000}") long low) {
        if (low < 0 || high <= low) throw new IllegalArgumentException("要求 0 <= notify.guard.low < high");
        this.clock = registry.config().clock();
        this.enabled = enabled;
        this.high = high;
        this.low = low;
        outbox = new Signal("api", registry);
        mq = new Signal("mq", registry);
        sender = new Signal("sender", registry);
        rejected = registry.counter("notify.backlog.rejected");
        registry.gauge("notify.backlog.blocked", this, g -> g.blocked() ? 1 : 0);
    }

    boolean blocked() {
        return enabled && (outbox.blocked() || mq.blocked() || sender.blocked());
    }

    void check(boolean urgent) {
        if (!urgent && blocked()) {
            rejected.increment();
            throw new ServiceException(ErrorCode.OVERLOADED);
        }
    }
}
