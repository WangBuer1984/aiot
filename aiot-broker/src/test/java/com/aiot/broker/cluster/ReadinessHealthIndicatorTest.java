// aiot-broker/src/test/java/com/aiot/broker/cluster/ReadinessHealthIndicatorTest.java
package com.aiot.broker.cluster;

import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

class ReadinessHealthIndicatorTest {

    @Test
    void healthyProtectionIsUp() {
        SelfProtection protection = new SelfProtection(
            Clock.fixed(Instant.parse("2026-12-19T00:00:00Z"), ZoneOffset.UTC), 10, 10, 1024, 1024);
        assertEquals(Status.UP, new ReadinessHealthIndicator(protection).health().getStatus());
    }

    @Test
    void thresholdBreachIsDown() {
        SelfProtection protection = new SelfProtection(
            Clock.fixed(Instant.parse("2026-12-19T00:00:00Z"), ZoneOffset.UTC), 10, 10, 1024, 1024);
        protection.recordOffHeapBytes(2048);
        assertEquals(Status.DOWN, new ReadinessHealthIndicator(protection).health().getStatus());
    }
}
