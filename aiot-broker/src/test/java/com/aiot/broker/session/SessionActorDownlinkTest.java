// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorDownlinkTest.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.DeliveryResultPublisher;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingIngress;
import com.aiot.contract.v1.DeliveryOutcome;
import com.aiot.contract.v1.DeliveryResult;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionActorDownlinkTest {

    private static final ActorTestKit KIT = ActorTestKit.create();
    private final SessionContext session = SessionTestKit.context("tbox-01", 17L);
    private RecordingEvents events;
    private RecordingResults results;
    private DownlinkSink sink;
    private ActorRef<SessionActor.Command> actor;

    @AfterAll
    static void shutdown() { KIT.shutdownTestKit(); }

    @BeforeEach
    void spawn() {
        events = new RecordingEvents();
        results = new RecordingResults();
        sink = new DownlinkSink();
        actor = KIT.spawn(SessionActor.create(session,
            new SessionServices(new RecordingIngress(), events, results, new InMemoryDirectory(),
                SessionTestKit.NODE, 2), sink));
        sink.opened(actor);
    }

    @Test
    void qos1PublishesThenRecordsPuback() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-1", "m-1", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        DownlinkSink.Sent sent = sink.sent.poll(3, TimeUnit.SECONDS);
        assertNotNull(sent);
        assertEquals(1, sent.qos());
        int packetId = sent.packetId();
        assertTrue(packetId >= 1 && packetId <= 65535);

        actor.tell(new SessionActor.DownlinkPubAck(packetId, false));
        DeliveryResult result = results.take();
        assertEquals("d-1", result.getDeliveryId());
        assertEquals(DeliveryOutcome.PUBACKED, result.getOutcome());
        assertFalse(result.getLate());
    }

    @Test
    void disconnectRecordsUnackedDownlinks() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-2", "m-2", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertNotNull(sink.sent.poll(3, TimeUnit.SECONDS));

        actor.tell(new SessionActor.DisconnectRequested(session,
            com.aiot.contract.v1.DisconnectReason.CONNECTION_LOST));
        DeliveryResult result = results.take();
        assertEquals(DeliveryOutcome.UNACKED_ON_DISCONNECT, result.getOutcome());
    }

    @Test
    void latePubackIsStillPubackedWithTheLateFlag() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-late", "m-late", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)));
        DownlinkSink.Sent sent = sink.sent.poll(3, TimeUnit.SECONDS);
        assertNotNull(sent);
        Thread.sleep(120);
        actor.tell(new SessionActor.DownlinkPubAck(sent.packetId(), true));
        DeliveryResult result = results.take();
        assertEquals(DeliveryOutcome.PUBACKED, result.getOutcome());
        assertTrue(result.getLate());
    }

    @Test
    void qos0RecordsLocalWriteOnly() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-3", "m-3", 0, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertEquals(DeliveryOutcome.SENT_UNCONFIRMED, results.take().getOutcome());
    }

    @Test
    void notWritableRecordsNotSent() throws Exception {
        sink.writable = false;
        actor.tell(new SessionActor.DeliverDownlink("d-4", "m-4", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertEquals(DeliveryOutcome.NOT_DELIVERED, results.take().getOutcome());
        assertTrue(sink.sent.isEmpty());
    }

    private static final class RecordingResults implements DeliveryResultPublisher {
        final BlockingQueue<DeliveryResult> results = new LinkedBlockingQueue<>();
        @Override public CompletableFuture<Void> publish(DeliveryResult result) {
            results.add(result);
            return CompletableFuture.completedFuture(null);
        }
        DeliveryResult take() throws InterruptedException {
            DeliveryResult next = results.poll(3, TimeUnit.SECONDS);
            if (next == null) throw new AssertionError("no delivery result within 3s");
            return next;
        }
    }

    private static final class DownlinkSink implements SessionActor.OutboundFrameSink {
        final BlockingQueue<Sent> sent = new LinkedBlockingQueue<>();
        volatile boolean writable = true;
        record Sent(int packetId, int qos, String topic) {}
        @Override public void opened(ActorRef<SessionActor.Command> ref) {}
        @Override public boolean isOpen() { return true; }
        @Override public boolean isWritable() { return writable; }
        @Override public boolean publishDownlink(int packetId, int qos, String topic, byte[] payload) {
            if (!writable) return false;
            sent.add(new Sent(packetId, qos, topic));
            return true;
        }
        @Override public void complete(SessionActor.Delivery delivery, boolean success) {}
        @Override public void closeConnection(com.aiot.contract.v1.DisconnectReason reason) {}
    }
}
