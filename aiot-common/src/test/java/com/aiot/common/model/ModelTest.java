// aiot-common/src/test/java/com/aiot/common/model/ModelTest.java
package com.aiot.common.model;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ModelTest {

    @Test
    void sessionKeyRejectsBlankPartsAndBuildsCanonicalKey() {
        assertEquals("prod:tbox-017", new SessionKey("prod", "tbox-017").canonicalKey());
        assertThrows(IllegalArgumentException.class, () -> new SessionKey("prod", " "));
        assertThrows(NullPointerException.class, () -> new SessionKey(null, "tbox-017"));
    }

    @Test
    void ingressEventPartitionKeyIsStablePerEndpoint() {
        RawIngressEvent first = event(UUID.randomUUID(), 1L);
        RawIngressEvent second = event(UUID.randomUUID(), 2L);

        assertEquals("prod:tbox-017", first.partitionKey());
        assertEquals("tbox-m1-r3", first.productRevision());
        assertNotEquals(first.connectionId(), second.connectionId());
        assertEquals(first.partitionKey(), second.partitionKey());
        assertNotEquals(first.partitionKey(), PartitionKeys.of("test", first.endpointId()));
    }

    @Test
    void prioritiesMapToTieredIngressTopics() {
        assertEquals("aiot.ingress.control.v1", IngressPriority.CONTROL.topicName());
        assertEquals("aiot.ingress.telemetry.v1", IngressPriority.TELEMETRY.topicName());
        assertEquals("aiot.ingress.history.v1", IngressPriority.HISTORY.topicName());
    }

    private static RawIngressEvent event(UUID eventId, long rxSeq) {
        return new RawIngressEvent(
            eventId, "prod", "tbox-017", 7L, rxSeq, IngressPriority.TELEMETRY,
            "aiot/v1/prod/tbox-017/up/telemetry", 1, false, (int) rxSeq, Instant.now(), new byte[]{1},
            "tbox-m1", "tbox-m1-r3", UUID.randomUUID(), System.nanoTime() + 1_000_000_000L
        );
    }
}
