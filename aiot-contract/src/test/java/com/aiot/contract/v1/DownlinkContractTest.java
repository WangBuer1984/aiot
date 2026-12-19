// aiot-contract/src/test/java/com/aiot/contract/v1/DownlinkContractTest.java
package com.aiot.contract.v1;

import io.grpc.MethodDescriptor;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DownlinkContractTest {

    @Test
    void pinsDownlinkFieldNumbersAndStatuses() {
        assertEquals(1, DeliverDownlinkRequest.getDescriptor().findFieldByName("delivery_id").getNumber());
        assertEquals(5, DeliverDownlinkRequest.getDescriptor().findFieldByName("owner").getNumber());
        assertEquals(4, Owner.getDescriptor().findFieldByName("epoch").getNumber());
        assertEquals(2, DeliverStatus.NOT_SENT.getNumber());
        assertEquals(3, DeliverStatus.UNKNOWN.getNumber());
        assertEquals(3, DeliveryOutcome.UNACKED_ON_DISCONNECT.getNumber());
    }

    @Test
    void exposesExactlyThreeRpcMethods() throws Exception {
        var methods = BrokerDownlinkGrpc.getServiceDescriptor().getMethods().stream()
            .map(MethodDescriptor::getFullMethodName).toList();
        assertEquals(3, methods.size());
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/DeliverDownlink"));
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/QueryDelivery"));
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/ForceDisconnect"));
    }

    @Test
    void deliveryResultRoundTrips() throws Exception {
        DeliveryResult result = DeliveryResult.newBuilder()
            .setDeliveryId("d-1").setMessageId("m-1").setScope("prod").setEndpointId("tbox-017")
            .setOutcome(DeliveryOutcome.PUBACKED).setQos(1).setOccurredAtMs(1_797_000_000_000L)
            .setReason("").build();
        assertEquals(result, DeliveryResult.parseFrom(result.toByteArray()));
    }
}
