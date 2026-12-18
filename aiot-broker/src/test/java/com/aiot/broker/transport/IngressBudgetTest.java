package com.aiot.broker.transport;

import java.time.Duration;
import org.junit.jupiter.api.Test;

import static com.aiot.common.model.IngressPriority.*;
import static org.junit.jupiter.api.Assertions.*;

class IngressBudgetTest {
    private final IngressBudget budget = new IngressBudget(6, Duration.ofSeconds(1),
        new IngressBudget.Limits(2, 80, 3, 100),
        new IngressBudget.Limits(2, 80, 3, 100),
        new IngressBudget.Limits(2, 80, 3, 100));

    @Test
    void nodeAndConnectionCountsAreIndependentAndCloseIsIdempotent() {
        var first = budget.window();
        var second = budget.window();
        var one = first.tryAcquire(HISTORY, 1);
        assertNotNull(first.tryAcquire(HISTORY, 1));
        assertNull(first.tryAcquire(HISTORY, 1));
        assertNotNull(second.tryAcquire(HISTORY, 1));
        assertNull(second.tryAcquire(HISTORY, 1));
        assertNotNull(first.tryAcquire(CONTROL, 1));
        assertNotNull(second.tryAcquire(TELEMETRY, 1));
        one.close();
        one.close();
        assertNotNull(second.tryAcquire(HISTORY, 1));
        assertNull(first.tryAcquire(HISTORY, 1));
    }

    @Test
    void failedByteReservationDoesNotConsumeASlotOrBorrowControlCapacity() {
        var first = budget.window();
        var second = budget.window();
        var full = first.tryAcquire(HISTORY, 80);
        assertNull(first.tryAcquire(HISTORY, 1));
        assertNull(second.tryAcquire(HISTORY, 21));
        assertNotNull(second.tryAcquire(HISTORY, 20));
        assertNotNull(first.tryAcquire(CONTROL, 80));
        full.close();
        assertNotNull(second.tryAcquire(HISTORY, 60));
    }

    @Test
    void qos0TokenBucketLimitsBurstyQosZero() {
        var rateLimited = new IngressBudget(6, Duration.ofSeconds(1),
            new IngressBudget.Limits(2, 80, 3, 100),
            new IngressBudget.Limits(2, 80, 3, 100),
            new IngressBudget.Limits(2, 80, 3, 100),
            2, 2);
        var window = rateLimited.window();
        assertTrue(window.tryAcquireQoS0());
        assertTrue(window.tryAcquireQoS0());
        assertFalse(window.tryAcquireQoS0());
        assertEquals(0, rateLimited.droppedQos0());
    }
}
