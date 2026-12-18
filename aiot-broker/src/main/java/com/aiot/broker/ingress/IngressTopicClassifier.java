// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;

/**
 * 首写 Kafka 之前按授权 Topic 的 type 段分级，不解码载荷。
 * Topic 形如 aiot/v1/{scope}/{endpointId}/up/{type}[/...]。
 */
public final class IngressTopicClassifier {

    private static final int TYPE_SEGMENT = 5;

    public IngressPriority classify(String mqttTopic) {
        if (mqttTopic == null) {
            return IngressPriority.TELEMETRY;
        }
        String[] segments = mqttTopic.split("/", TYPE_SEGMENT + 2);
        if (segments.length <= TYPE_SEGMENT) {
            return IngressPriority.TELEMETRY;
        }
        return switch (segments[TYPE_SEGMENT]) {
            case "reply" -> IngressPriority.CONTROL;
            case "history" -> IngressPriority.HISTORY;
            default -> IngressPriority.TELEMETRY;
        };
    }
}
