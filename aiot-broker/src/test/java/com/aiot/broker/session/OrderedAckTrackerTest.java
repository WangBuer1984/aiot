// aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
package com.aiot.broker.session;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OrderedAckTrackerTest {

    @Test
    void releasesPubacksStrictlyInReceiveOrderNotPacketIdOrder() {
        OrderedAckTracker<Integer> tracker = new OrderedAckTracker<>(8);
        long s1 = tracker.register(41);
        long s2 = tracker.register(7);
        long s3 = tracker.register(25);

        assertEquals(List.of(), tracker.markPersisted(s2));
        assertEquals(List.of(), tracker.markPersisted(s3));
        assertEquals(List.of(41, 7, 25), tracker.markPersisted(s1));
        assertEquals(0, tracker.inFlightCount());
    }

    @Test
    void rejectsWhenInFlightWindowIsFull() {
        OrderedAckTracker<Integer> tracker = new OrderedAckTracker<>(1);
        tracker.register(10);
        assertThrows(IllegalStateException.class, () -> tracker.register(11));
    }
}
