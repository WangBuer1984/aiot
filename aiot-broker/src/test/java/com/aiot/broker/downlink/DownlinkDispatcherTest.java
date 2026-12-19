// aiot-broker/src/test/java/com/aiot/broker/downlink/DownlinkDispatcherTest.java
package com.aiot.broker.downlink;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionTestKit;
import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverStatus;
import com.aiot.contract.v1.Owner;
import com.google.protobuf.ByteString;
import com.aiot.common.id.IdGenerator;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class DownlinkDispatcherTest {

    private final SessionContext session = SessionTestKit.context("tbox-01", 17L);
    private final NodeIdentity self = SessionTestKit.NODE;
    private final RecordingDispatcherSink sink = new RecordingDispatcherSink(session);

    @Test
    void ownerMismatchIsNotSentAndDoesNotReachTheSession() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        DeliverDownlinkRequest request = request("d-1", "boot-other", 17L);
        assertEquals(DeliverStatus.NOT_SENT, dispatcher.deliver(request).getStatus());
        assertEquals(0, sink.delivered.size());
    }

    @Test
    void matchingOwnerIsAcceptedAndDuplicateReturnsTheFirstResult() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        assertEquals(DeliverStatus.ACCEPTED, dispatcher.deliver(request("d-2", "boot-1", 17L)).getStatus());
        assertEquals(DeliverStatus.ACCEPTED, dispatcher.deliver(request("d-2", "boot-1", 17L)).getStatus());
        assertEquals(1, sink.delivered.size());
    }

    @Test
    void concurrentDuplicateDeliveryIsSentOnlyOnce() throws Exception {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var futures = java.util.stream.IntStream.range(0, 2)
                .mapToObj(i -> pool.submit(() -> dispatcher.deliver(request("d-race", "boot-1", 17L))))
                .toList();
            assertEquals(DeliverStatus.ACCEPTED, futures.get(0).get().getStatus());
            assertEquals(DeliverStatus.ACCEPTED, futures.get(1).get().getStatus());
            assertEquals(1, sink.delivered.size());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void unknownDeliveryIsUnknown() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        assertEquals(DeliverStatus.UNKNOWN, dispatcher.query("missing").getStatus());
    }

    private DeliverDownlinkRequest request(String deliveryId, String bootId, long epoch) {
        return DeliverDownlinkRequest.newBuilder()
            .setDeliveryId(deliveryId).setMessageId("m-" + deliveryId)
            .setScope("prod").setEndpointId("tbox-01")
            .setOwner(Owner.newBuilder().setNodeId("broker-test").setBootId(bootId)
                .setConnectionId(ByteString.copyFrom(IdGenerator.toBytes(session.connectionId())))
                .setEpoch(epoch).build())
            .setQos(1).setTopic("aiot/v1/prod/tbox-01/down/req")
            .setPayload(ByteString.copyFrom(new byte[]{1}))
            .build();
    }

    private static final class RecordingDispatcherSink implements DownlinkDispatcher.SessionSink {
        private final SessionContext session;
        final List<DeliverDownlinkRequest> delivered = new CopyOnWriteArrayList<>();

        RecordingDispatcherSink(SessionContext session) { this.session = session; }

        @Override public Optional<SessionContext> find(com.aiot.common.model.SessionKey key) {
            return key.equals(session.sessionKey()) ? Optional.of(session) : Optional.empty();
        }

        @Override public boolean deliver(SessionContext session, DeliverDownlinkRequest request) {
            delivered.add(request);
            return true;
        }
    }
}
