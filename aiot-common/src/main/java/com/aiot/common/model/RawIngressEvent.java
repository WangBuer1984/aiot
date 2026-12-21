// aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java
package com.aiot.common.model;

import java.time.Instant;
import java.util.UUID;

public record RawIngressEvent(
    UUID eventId,
    String scope,
    String endpointId,
    long epoch,
    long rxSeq,
    IngressPriority priority,
    String mqttTopic,
    int qos,
    boolean dup,
    Integer packetId,
    Instant receivedAtUtc,
    byte[] payload,
    String productId,
    String productRevision,
    UUID connectionId,
    long deadlineNanos
) {
    public String partitionKey() {
        return PartitionKeys.of(scope, endpointId);
    }
}
