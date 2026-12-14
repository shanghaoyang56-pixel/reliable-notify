package com.reliable.notify.api.service.notify;

import com.reliable.notify.common.ServiceException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BacklogGuardTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    void allSourcesUseHysteresisAndAllowUrgent() {
        var guard = new BacklogGuard(registry, true, 10, 3);
        for (var signal : new BacklogGuard.Signal[]{guard.outbox, guard.mq, guard.sender}) {
            signal.update(9);
            guard.check(false);
            signal.update(10);
            guard.check(true);
            assertEquals(429, assertThrows(ServiceException.class, () -> guard.check(false)).getCode());
            signal.update(4);
            assertTrue(guard.blocked());
            signal.update(3);
            assertFalse(guard.blocked());
        }
        assertEquals(3.0, registry.get("notify.backlog.rejected").counter().count());
    }

    @Test
    void recoveryRequiresAllOverloadedSourcesToRecover() {
        var guard = new BacklogGuard(registry, true, 10, 3);
        guard.outbox.update(15);
        guard.mq.update(12);
        guard.outbox.update(0);
        assertTrue(guard.blocked());
        guard.mq.update(0);
        assertFalse(guard.blocked());
    }

    @Test
    void disabledStillSamples() {
        var guard = new BacklogGuard(registry, false, 10, 3);
        guard.sender.update(100);
        guard.check(false);
        assertEquals(100.0, registry.get("notify.backlog.messages").tag("source","sender").gauge().value());
    }

    @Test
    void expiredSampleCannotKeepRejecting() {
        var clock = new io.micrometer.core.instrument.MockClock();
        var meters = new SimpleMeterRegistry(io.micrometer.core.instrument.simple.SimpleConfig.DEFAULT, clock);
        var guard = new BacklogGuard(meters, true, 10, 3);
        guard.mq.update(10);
        clock.add(java.time.Duration.ofSeconds(44));
        assertTrue(guard.blocked());
        clock.add(java.time.Duration.ofSeconds(1));
        assertFalse(guard.blocked());
        assertEquals(0.0, meters.get("notify.backlog.fresh").tag("source", "mq").gauge().value());
    }

    @Test
    void invalidThresholdsFailFast() {
        assertThrows(IllegalArgumentException.class, () -> new BacklogGuard(registry, true, 3, 3));
    }
}
