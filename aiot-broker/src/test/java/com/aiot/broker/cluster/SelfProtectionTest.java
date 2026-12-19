// aiot-broker/src/test/java/com/aiot/broker/cluster/SelfProtectionTest.java
package com.aiot.broker.cluster;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

class SelfProtectionTest {

    @Test
    void connectionCapIsEnforcedIndependentlyOfRate() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 2, 10, 1024, 1024);
        assertTrue(protection.tryConnect());
        assertTrue(protection.tryConnect());
        assertFalse(protection.tryConnect(), "connection cap");
        protection.onDisconnect();
        assertTrue(protection.tryConnect());
    }

    @Test
    void connectRateIsEnforcedPerSecond() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 10, 1, 1024, 1024);
        assertTrue(protection.tryConnect());
        assertFalse(protection.tryConnect(), "connect rate cap");
        clock.advance(Duration.ofSeconds(2));
        assertTrue(protection.tryConnect());
    }

    @Test
    void offHeapAndKafkaThresholdsFlipReadiness() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 10, 10, 1024, 1024);
        protection.recordOffHeapBytes(2048);
        assertFalse(protection.isReady());
        protection.recordOffHeapBytes(512);
        assertTrue(protection.isReady());
        protection.recordKafkaInFlight(2048);
        assertFalse(protection.isReady());
        assertFalse(protection.tryConnect(), "kafka overload must reject CONNECT");
    }

    private static final class MutableClock extends Clock {
        private Instant now;
        MutableClock(Instant now) { this.now = now; }
        void advance(Duration by) { now = now.plus(by); }
        @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
        @Override public long millis() { return now.toEpochMilli(); }
    }
}
