// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
package com.aiot.broker.session;

import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.ManualIngress;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingResults;
import com.aiot.broker.session.SessionTestKit.RecordingSink;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.id.IdGenerator;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class SessionActorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final long EPOCH = 17L;

    private ManualIngress ingress;
    private RecordingEvents events;
    private InMemoryDirectory directory;
    private RecordingSink sink;
    private ActorRef<SessionActor.Command> actor;
    private final SessionContext session = SessionTestKit.context("tbox-01", EPOCH);

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @BeforeEach
    void spawnSession() {
        ingress = new ManualIngress();
        events = new RecordingEvents();
        directory = new InMemoryDirectory();
        sink = new RecordingSink();
        actor = testKit.spawn(SessionActor.create(
            session,
            new SessionServices(ingress, events, new RecordingResults(), directory, SessionTestKit.NODE, 2),
            sink
        ));
    }

    @Test
    void sendsPubacksStrictlyInReceiveOrderOnlyAfterKafkaAck() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 41));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/reply", 1, 7));
        ManualIngress.Pending first = ingress.take();
        ManualIngress.Pending second = ingress.take();

        assertEquals(IngressPriority.TELEMETRY, first.event().priority());
        assertEquals(IngressPriority.CONTROL, second.event().priority());
        assertEquals("prod", first.event().scope());
        assertEquals(EPOCH, first.event().epoch());
        assertEquals(session.connectionId(), first.event().connectionId());
        assertEquals("tbox-m1", first.event().productId());
        assertEquals("tbox-m1-r3", first.event().productRevision());

        // 第二条先被 Kafka 确认，不能跳号回 PUBACK
        second.succeed();
        assertNull(sink.pubAcks.poll(200, TimeUnit.MILLISECONDS));

        first.succeed();
        assertEquals(41, sink.pubAcks.poll(3, TimeUnit.SECONDS));
        assertEquals(7, sink.pubAcks.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void qos0UplinkIsWrittenButNeverAcknowledged() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 0, null));
        ManualIngress.Pending uplink = ingress.take();
        uplink.succeed();

        assertEquals(0, uplink.event().qos());
        assertNull(sink.pubAcks.poll(200, TimeUnit.MILLISECONDS));
    }

    @Test
    void emitsOnlineThenOfflineWithReasonAndUnregistersFromDirectory() throws Exception {
        SessionEvent online = events.take();
        assertEquals(SessionEventType.ONLINE, online.getType());
        assertEquals("tbox-01", online.getEndpointId());
        assertEquals("prod", online.getScope());
        assertEquals(EPOCH, online.getEpoch());
        assertEquals("broker-test", online.getNodeId());
        assertEquals("boot-1", online.getBootId());
        assertEquals("10.0.0.8:50123", online.getRemoteAddress());
        assertEquals(60, online.getKeepAliveSeconds());
        assertEquals(16, online.getEventId().size());

        assertEquals(session.connectionId(), IdGenerator.fromBytes(online.getConnectionId().toByteArray()));
        actor.tell(new SessionActor.DisconnectRequested(session, DisconnectReason.KEEPALIVE_TIMEOUT));

        SessionEvent offline = events.take();
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, offline.getReason());
        assertEquals(EPOCH, offline.getEpoch());
        assertEquals(online.getConnectionId(), offline.getConnectionId());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, sink.closes.poll(3, TimeUnit.SECONDS));
        awaitUnregistered("prod:tbox-01@17");
        assertEquals(session.connectionId(), directory.unregisteredIds.getFirst());
    }

    @Test
    void closesWithPersistFailedAndNeverAcksWhenKafkaWriteFails() throws Exception {
        events.take();
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 41));
        ingress.take().future().completeExceptionally(new IllegalStateException("ISR below min"));

        assertEquals(DisconnectReason.PERSIST_FAILED, sink.closes.poll(3, TimeUnit.SECONDS));
        assertEquals(DisconnectReason.PERSIST_FAILED, events.take().getReason());
        assertTrue(sink.pubAcks.isEmpty());
    }

    @Test
    void dropsQos0UplinkAndKeepsTheConnectionWhenKafkaWriteFails() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 0, null));
        ingress.take().future().completeExceptionally(new IllegalStateException("in-flight budget exhausted"));

        assertNull(sink.closes.poll(200, TimeUnit.MILLISECONDS));

        // 连接仍然可用：随后的 QoS 1 照常确认
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 9));
        ingress.take().succeed();
        assertEquals(9, sink.pubAcks.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void closesWithProtocolErrorWhenInFlightWindowIsExceeded() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 1));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 2));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 3));

        assertEquals(DisconnectReason.PROTOCOL_ERROR, sink.closes.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void ignoresCommandsCarryingAnotherEpoch() throws Exception {
        for (long epoch : new long[]{EPOCH - 1, EPOCH}) {
            var stale = SessionTestKit.context("tbox-01", epoch);
            actor.tell(publish(stale, "aiot/v1/prod/tbox-01/up/telemetry", 41));
            actor.tell(new SessionActor.DisconnectRequested(stale, DisconnectReason.SUPERSEDED));
        }

        assertNull(ingress.pending.poll(200, TimeUnit.MILLISECONDS));
        assertTrue(sink.closes.isEmpty());
    }

    private void awaitUnregistered(String entry) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!directory.unregistered.contains(entry) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(directory.unregistered.contains(entry), "expected unregister of " + entry);
    }

    @Test
    void expiredQos0InMailboxIsDroppedNotClosed() throws Exception {
        actor.tell(new SessionActor.InboundPublish(session, new SessionActor.Delivery(1, null, System.nanoTime() - 1),
            IngressPriority.TELEMETRY, "aiot/v1/prod/tbox-01/up/telemetry", false, Instant.now(), new byte[1]));
        assertNull(sink.closes.poll(300, TimeUnit.MILLISECONDS));
        assertTrue(ingress.pending.isEmpty());
        assertTrue(sink.pubAcks.isEmpty());
    }

    @Test
    void expiredInMailboxIsNeverSubmitted() throws Exception {
        actor.tell(new SessionActor.InboundPublish(session, new SessionActor.Delivery(1, 7, System.nanoTime() - 1),
            IngressPriority.CONTROL, "aiot/v1/prod/tbox-01/up/reply", false, Instant.now(), new byte[1]));
        assertEquals(DisconnectReason.PERSIST_FAILED, sink.closes.poll(3, TimeUnit.SECONDS));
        assertTrue(ingress.pending.isEmpty());
        assertTrue(sink.pubAcks.isEmpty());
    }

    private SessionActor.InboundPublish publish(String topic, int qos, Integer packetId) {
        return publish(session, topic, qos == 0 ? null : packetId);
    }

    static SessionActor.InboundPublish publish(SessionContext session, String topic, Integer packetId) {
        var delivery = new SessionActor.Delivery(1, packetId, System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
        return new SessionActor.InboundPublish(session, delivery, new IngressTopicClassifier().classify(topic),
            topic, false, Instant.now(), new byte[]{1, 2});
    }
}
