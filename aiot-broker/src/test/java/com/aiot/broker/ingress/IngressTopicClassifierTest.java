// aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IngressTopicClassifierTest {

    private final IngressTopicClassifier classifier = new IngressTopicClassifier();

    @Test
    void routesRepliesToControlAndBackfillToHistory() {
        assertEquals(IngressPriority.CONTROL, classifier.classify("aiot/v1/prod/tbox-01/up/reply"));
        assertEquals(IngressPriority.CONTROL, classifier.classify("aiot/v1/prod/tbox-01/up/reply/readFirmwareVersion"));
        assertEquals(IngressPriority.HISTORY, classifier.classify("aiot/v1/prod/tbox-01/up/history"));
    }

    @Test
    void routesEverythingElseToTelemetry() {
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/telemetry"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/event"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/shadow"));
    }

    @Test
    void doesNotPromoteTopicsThatMerelyEndWithReply() {
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/event/reply"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify(null));
    }
}
