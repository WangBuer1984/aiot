// aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java
package com.aiot.contract.v1;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionEventContractTest {

    @Test
    void keepsPublishedFieldNumbersAndEnumValuesStable() throws Exception {
        assertTrue(SessionEvent.getDescriptor().isReservedNumber(4));
        assertEquals(14, SessionEvent.getDescriptor().findFieldByName("connection_id").getNumber());
        assertEquals(6, SessionEvent.getDescriptor().findFieldByName("epoch").getNumber());
        assertEquals(12, SessionEvent.getDescriptor().findFieldByName("reason").getNumber());
        assertEquals(3, DisconnectReason.SUPERSEDED.getNumber());
        assertEquals(11, DisconnectReason.NODE_FAILED.getNumber());

        SessionEvent offline = SessionEvent.newBuilder()
            .setType(SessionEventType.OFFLINE)
            .setEndpointId("tbox-017")
            .setEpoch(42L)
            .setReason(DisconnectReason.KEEPALIVE_TIMEOUT)
            .build();

        SessionEvent parsed = SessionEvent.parseFrom(offline.toByteArray());
        assertEquals(SessionEventType.OFFLINE, parsed.getType());
        assertEquals(42L, parsed.getEpoch());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, parsed.getReason());
    }
}
