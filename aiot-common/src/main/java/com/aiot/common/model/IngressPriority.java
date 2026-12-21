// aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java
package com.aiot.common.model;

public enum IngressPriority {
    CONTROL("aiot.ingress.control.v1"),
    TELEMETRY("aiot.ingress.telemetry.v1"),
    HISTORY("aiot.ingress.history.v1");

    private final String kafkaTopic;

    IngressPriority(String kafkaTopic) {
        this.kafkaTopic = kafkaTopic;
    }

    public String topicName() {
        return kafkaTopic;
    }
}
