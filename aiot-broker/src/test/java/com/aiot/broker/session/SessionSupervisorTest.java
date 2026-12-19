// aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
package com.aiot.broker.session;

import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.ManualIngress;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingResults;
import com.aiot.broker.session.SessionTestKit.RecordingSink;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionSupervisorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final String TOPIC = "aiot/v1/prod/tbox-01/up/telemetry";

    private ManualIngress ingress;
    private RecordingEvents events;
    private InMemoryDirectory directory;
    private ActorRef<SessionSupervisor.Command> supervisor;

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @BeforeEach
    void spawnSupervisor() {
        ingress = new ManualIngress();
        events = new RecordingEvents();
        directory = new InMemoryDirectory();
        supervisor = testKit.spawn(SessionSupervisor.create(
            new SessionServices(ingress, events, new RecordingResults(), directory, SessionTestKit.NODE, 16)
        ));
    }

    @Test
    void sameEpochNewConnectionAlsoSupersedesTheOldOne() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();
        var old = SessionTestKit.context("tbox-01", 2L);
        var current = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(old, older));
        older.actor.get(3, TimeUnit.SECONDS).tell(SessionActorTest.publish(old, TOPIC, 5));
        var late = ingress.take();
        supervisor.tell(new SessionSupervisor.OpenSession(current, newer));
        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        takeEvent(SessionEventType.OFFLINE);
        late.succeed();
        var active = newer.actor.get(3, TimeUnit.SECONDS);
        active.tell(new SessionActor.DisconnectRequested(old, DisconnectReason.CONNECTION_LOST));
        active.tell(SessionActorTest.publish(current, TOPIC, 6));
        ingress.take().succeed();
        assertEquals(6, newer.pubAcks.poll(3, TimeUnit.SECONDS));
        assertTrue(older.pubAcks.isEmpty());
        assertTrue(newer.closes.isEmpty());
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 3L), new RecordingSink()));
        assertEquals(DisconnectReason.SUPERSEDED, newer.closes.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void collidingKeysDoNotCollideInTheActorSystem() throws Exception {
        assertEquals("prod:Aa".hashCode(), "prod:BB".hashCode());
        for (String endpoint : java.util.List.of("Aa", "BB")) {
            supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context(endpoint, 2L), new RecordingSink()));
            assertEquals(endpoint, events.take().getEndpointId());
        }
    }

    @Test
    void newerConnectionOfTheSameEndpointSupersedesTheOlderOne() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 1L), older));
        var current = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(current, newer));

        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        SessionEvent offline = takeEvent(SessionEventType.OFFLINE);
        assertEquals(1L, offline.getEpoch());
        assertEquals(DisconnectReason.SUPERSEDED, offline.getReason());

        // 旧连接残留的上行不再进入会话，新连接的上行正常路由
        var active = newer.actor.get(3, TimeUnit.SECONDS);
        active.tell(SessionActorTest.publish(SessionTestKit.context("tbox-01", 1L), TOPIC, 5));
        active.tell(SessionActorTest.publish(current, TOPIC, 6));
        assertEquals(6, ingress.take().event().packetId());
        assertNull(ingress.pending.poll(200, TimeUnit.MILLISECONDS));
        assertTrue(newer.closes.isEmpty());
    }

    @Test
    void closesConnectionWhoseOpenSessionArrivesAfterANewerEpoch() throws Exception {
        RecordingSink newer = new RecordingSink();
        RecordingSink stale = new RecordingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), newer));
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 1L), stale));

        assertEquals(DisconnectReason.SUPERSEDED, stale.closes.poll(3, TimeUnit.SECONDS));
        assertNull(newer.closes.poll(200, TimeUnit.MILLISECONDS));
    }

    @Test
    void delayedOpenAtSameEpochDoesNotReplaceTheLatestRegistration() throws Exception {
        RecordingSink current = new RecordingSink();
        RecordingSink stale = new RecordingSink();
        var old = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), current));
        supervisor.tell(new SessionSupervisor.OpenSession(old, stale));
        assertEquals(DisconnectReason.SUPERSEDED, stale.closes.poll(3, TimeUnit.SECONDS));
        assertTrue(current.closes.isEmpty());
    }

    @Test
    void closedSinkNeverSpawnsASessionOrEmitsOnline() throws Exception {
        RecordingSink closed = new RecordingSink();
        closed.closeConnection(DisconnectReason.CONNECTION_LOST);
        var session = SessionTestKit.context("tbox-01", 2L);

        supervisor.tell(new SessionSupervisor.OpenSession(session, closed));

        assertNull(closed.actor.getNow(null));
        assertNull(events.events.poll(200, TimeUnit.MILLISECONDS));
        assertTrue(directory.unregistered.contains("prod:tbox-01@2"));
    }

    @Test
    void directoryOwnershipOverridesEpochWhenDecidingTakeover() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();
        var current = SessionTestKit.context("tbox-01", 9L);
        supervisor.tell(new SessionSupervisor.OpenSession(current, older));
        // 新连接已从目录接管 current：epoch 因回滚更低，但 previousConnectionId 指向 current
        var takeover = new SessionContext(current.sessionKey(), 1L, java.util.UUID.randomUUID(),
            current.registrationOrder() + 1, "tbox-m1", "tbox-m1-r3", "10.0.0.8:50123", 60,
            current.connectionId().toString());

        supervisor.tell(new SessionSupervisor.OpenSession(takeover, newer));

        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        assertTrue(newer.closes.isEmpty());
    }

    private SessionEvent takeEvent(SessionEventType type) throws InterruptedException {
        SessionEvent event = events.take();
        while (event.getType() != type) {
            event = events.take();
        }
        return event;
    }

}
