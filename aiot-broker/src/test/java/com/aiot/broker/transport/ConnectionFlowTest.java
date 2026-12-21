package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.session.SessionTestKit;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.aiot.common.model.IngressPriority.HISTORY;
import static io.netty.handler.codec.mqtt.MqttQoS.*;
import static org.junit.jupiter.api.Assertions.*;

/** 在真实编解码器之外精确控制同一批次解帧、可写状态、时间和回调顺序。 */
class ConnectionFlowTest {
    private static final ActorTestKit KIT = ActorTestKit.create();
    private static final String TOPIC = "aiot/v1/prod/box/up/history";
    private final TestProbe<SessionSupervisor.Command> supervisor = KIT.createTestProbe();
    private final TestProbe<SessionActor.Command> actor = KIT.createTestProbe();
    private final InMemoryDirectory directory = new InMemoryDirectory();
    private final IngressBudget.Limits limits = new IngressBudget.Limits(1, 128, 2, 256);
    private final IngressBudget budget = new IngressBudget(3, Duration.ofSeconds(2), limits, limits, limits);
    private final EmbeddedChannel channel = new EmbeddedChannel();
    private SessionActor.OutboundFrameSink sink;
    private DeviceJwtVerifier verifier;
    private String token;

    @BeforeEach
    void setUp() throws Exception {
        var generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        var pair = generator.generateKeyPair();
        verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("key", (ECPublicKey) pair.getPublic()));
        token = new DeviceJwtIssuer("key", (ECPrivateKey) pair.getPrivate()).issue(
            new DeviceClaims("box", "prod", "p", "v", 1, "jti", Instant.now().plusSeconds(120)));
        var services = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
            (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(), budget, SessionTestKit.NODE, SessionTestKit.NOOP_NODE_CLIENT, SessionTestKit.NOOP_SELF_PROTECTION);
        channel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
        channel.pipeline().addLast(new MqttConnectionHandler(services));
    }

    @AfterEach
    void finish() { channel.finishAndReleaseAll(); }

    @AfterAll
    static void shutdown() { KIT.shutdownTestKit(); }

    private void connect() {
        channel.writeInbound(MqttTestClient.connect("box", token, 60));
        channel.runPendingTasks();
        sink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
        sink.opened(actor.ref());
        channel.runPendingTasks();
        assertInstanceOf(MqttConnAckMessage.class, channel.readOutbound());
    }

    private SessionActor.Delivery send() {
        var frame = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 7, new byte[12]);
        channel.writeInbound(frame);
        assertEquals(0, frame.refCnt());
        return actor.expectMessageClass(SessionActor.InboundPublish.class).delivery();
    }

    @Test
    void stopsReadingDropsAlreadyDecodedQosZeroAndResumesAfterAck() {
        connect();
        var delivery = send();
        assertFalse(channel.config().isAutoRead());
        channel.writeInbound(MqttTestClient.publish(TOPIC, AT_MOST_ONCE, 0, new byte[1]));
        assertEquals(1, budget.droppedQos0());
        actor.expectNoMessage(Duration.ofMillis(20));
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertEquals(7, ((MqttPubAckMessage) channel.readOutbound()).variableHeader().messageId());
        assertTrue(channel.config().isAutoRead());
        assertEquals(0, budget.inFlightBytes(HISTORY));
    }

    @Test
    void alreadyDecodedQosOneCannotQueueBehindSaturation() {
        connect();
        var delivery = send();
        channel.writeInbound(MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 8, new byte[1]));
        assertClosedWithoutAck(delivery);
    }

    @Test
    void timeoutReclaimsPermitEvenIfPublisherNeverResponds() {
        connect();
        var delivery = send();
        channel.advanceTimeBy(3, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertClosedWithoutAck(delivery);
    }

    @Test
    void unwritableAtAckCannotBuildAnOutboundQueue() {
        connect();
        var delivery = send();
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false);
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertClosedWithoutAck(delivery);
    }

    @Test
    void channelCloseReclaimsQuotaBeforeLateSuccess() {
        connect();
        var delivery = send();
        channel.close();
        assertClosedWithoutAck(delivery);
    }

    private void assertClosedWithoutAck(SessionActor.Delivery delivery) {
        assertFalse(channel.isActive());
        assertEquals(0, budget.inFlight(HISTORY));
        assertEquals(0, budget.inFlightBytes(HISTORY));
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertNull(channel.readOutbound());
        assertEquals(0, budget.inFlight(HISTORY));
    }

    @Test
    void nodeSaturationPausesReadsWithoutClosingTheConnection() {
        // 另一条连接占满节点级补传额度（8/10 = 80%），本连接自身窗口仍有余量
        var shared = new IngressBudget(16, Duration.ofSeconds(2),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024));
        var other = shared.window();
        List<IngressBudget.Window.Permit> held = new ArrayList<>();
        for (int i = 0; i < 8; i++) held.add(other.tryAcquire(HISTORY, 1));

        var nodeChannel = new EmbeddedChannel();
        var nodeServices = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
            (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(), shared, SessionTestKit.NODE, SessionTestKit.NOOP_NODE_CLIENT, SessionTestKit.NOOP_SELF_PROTECTION);
        nodeChannel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
        nodeChannel.pipeline().addLast(new MqttConnectionHandler(nodeServices));
        try {
            nodeChannel.writeInbound(MqttTestClient.connect("box", token, 60));
            nodeChannel.runPendingTasks();
            var nodeSink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
            nodeSink.opened(actor.ref());
            nodeChannel.runPendingTasks();
            assertInstanceOf(MqttConnAckMessage.class, nodeChannel.readOutbound());
            assertTrue(nodeChannel.config().isAutoRead());

            nodeChannel.writeInbound(MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 7, new byte[12]));
            nodeChannel.runPendingTasks();
            var delivery = actor.expectMessageClass(SessionActor.InboundPublish.class).delivery();
            assertTrue(nodeChannel.isActive());
            assertFalse(nodeChannel.config().isAutoRead());
            nodeSink.complete(delivery, true);
            nodeChannel.runPendingTasks();
            assertEquals(7, ((MqttPubAckMessage) nodeChannel.readOutbound()).variableHeader().messageId());
            // 节点级额度仍被占着：继续暂停读取
            assertFalse(nodeChannel.config().isAutoRead());

            nodeChannel.advanceTimeBy(3, TimeUnit.SECONDS);
            nodeChannel.runScheduledPendingTasks();
            assertTrue(nodeChannel.isActive());
            assertNull(nodeChannel.readOutbound());

            // 跨过 1.5×KeepAlive 的读空闲阈值：暂停读取不能被误判为终端失联
            nodeChannel.advanceTimeBy(100, TimeUnit.SECONDS);
            nodeChannel.runScheduledPendingTasks();
            assertTrue(nodeChannel.isActive(), "paused reads must not trigger KEEPALIVE_TIMEOUT");

            held.forEach(IngressBudget.Window.Permit::close);
            nodeChannel.advanceTimeBy(5, TimeUnit.SECONDS); // 退避后的下一次轮询
            nodeChannel.runScheduledPendingTasks();
            assertTrue(nodeChannel.config().isAutoRead());
            assertEquals(0, shared.inFlight(HISTORY));
        } finally {
            held.forEach(IngressBudget.Window.Permit::close);
            nodeChannel.finishAndReleaseAll();
        }
    }

    @Test
    void qos0RateLimitDropsExcessBeforeTouchingSharedBudget() {
        connect();
        var rateBudget = new IngressBudget(16, Duration.ofSeconds(2),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            2, 2);
        // 替换 budget 以便精确控制；重新建连
        var newChannel = new EmbeddedChannel();
        var newServices = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
            (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(), rateBudget, SessionTestKit.NODE, SessionTestKit.NOOP_NODE_CLIENT, SessionTestKit.NOOP_SELF_PROTECTION);
        newChannel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
        newChannel.pipeline().addLast(new MqttConnectionHandler(newServices));
        try {
            newChannel.writeInbound(MqttTestClient.connect("box", token, 60));
            newChannel.runPendingTasks();
            var newSink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
            newSink.opened(actor.ref());
            newChannel.runPendingTasks();
            assertInstanceOf(MqttConnAckMessage.class, newChannel.readOutbound());

            for (int i = 0; i < 3; i++) {
                newChannel.writeInbound(MqttTestClient.publish(TOPIC, AT_MOST_ONCE, 0, new byte[1]));
                newChannel.runPendingTasks();
            }
            // 前两 token 已发放，第三条超出 rate/burst 被丢弃
            assertEquals(1, rateBudget.droppedQos0());
            assertTrue(newChannel.isActive());
        } finally {
            newChannel.finishAndReleaseAll();
        }
    }

    @Test
    void timeSyncRepliesShareTheQos0TokenBucket() throws Exception {
        var rateBudget = new IngressBudget(16, Duration.ofSeconds(2),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            new IngressBudget.Limits(8, 4096, 10, 8 * 1024),
            1, 1);
        var nodeChannel = new EmbeddedChannel();
        var nodeServices = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
            (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(), rateBudget, SessionTestKit.NODE, SessionTestKit.NOOP_NODE_CLIENT, SessionTestKit.NOOP_SELF_PROTECTION);
        nodeChannel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
        nodeChannel.pipeline().addLast(new MqttConnectionHandler(nodeServices));
        try {
            nodeChannel.writeInbound(MqttTestClient.connect("box", token, 60));
            nodeChannel.runPendingTasks();
            var nodeSink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
            nodeSink.opened(actor.ref());
            nodeChannel.runPendingTasks();
            assertInstanceOf(MqttConnAckMessage.class, nodeChannel.readOutbound());

            String timeTopic = "aiot/v1/prod/box/up/time";
            nodeChannel.writeInbound(MqttTestClient.publish(timeTopic, AT_MOST_ONCE, 0, new byte[8]));
            nodeChannel.runPendingTasks();
            var reply = (MqttPublishMessage) nodeChannel.readOutbound();
            assertNotNull(reply, "first time-sync request must be answered");
            reply.release();

            nodeChannel.writeInbound(MqttTestClient.publish(timeTopic, AT_MOST_ONCE, 0, new byte[8]));
            nodeChannel.runPendingTasks();
            assertNull(nodeChannel.readOutbound(), "second request exceeds the QoS 0 token bucket");
            assertEquals(1, rateBudget.droppedQos0());
        } finally {
            nodeChannel.finishAndReleaseAll();
        }
    }

    @Test
    void qos0StallDropsInsteadOfClosingTheConnection() throws Exception {
        connect();
        channel.writeInbound(MqttTestClient.publish(TOPIC, AT_MOST_ONCE, 0, new byte[1]));
        channel.runPendingTasks();

        channel.advanceTimeBy(3, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();

        assertTrue(channel.isActive(), "a stalled QoS 0 write must not close the connection");
        assertEquals(1, budget.droppedQos0());
    }

    @Test
    void pubackForDownlinkIsForwardedToTheSession() throws Exception {
        connect();
        channel.writeInbound(new MqttPubAckMessage(
            new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
            MqttMessageIdVariableHeader.from(42)));
        channel.runPendingTasks();
        assertEquals(42, actor.expectMessageClass(SessionActor.DownlinkPubAck.class).packetId());
    }

    @Test
    void controlResponsesAreDroppedWhenChannelIsNotWritable() throws Exception {
        connect();
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false);
        channel.writeInbound(new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0)));
        channel.runPendingTasks();
        assertNull(channel.readOutbound());
        assertTrue(channel.isActive());
    }

    @Test
    void rejectsExcessPipelinedBytesAndCompensatesLateRegistration() {
        directory.gate = new CompletableFuture<>();
        channel.writeInbound(MqttTestClient.connect("box", token, 60));
        channel.runPendingTasks();
        var first = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 1, new byte[96 * 1024]);
        var second = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 2, new byte[96 * 1024]);
        var third = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 3, new byte[96 * 1024]);
        channel.writeInbound(first, second, third);
        assertFalse(channel.isActive());
        assertEquals(0, first.refCnt() + second.refCnt() + third.refCnt());
        directory.gate.complete(null);
        channel.runPendingTasks();
        assertEquals(1, directory.registeredIds.size());
        assertEquals(directory.registeredIds, directory.unregisteredIds);
        supervisor.expectNoMessage(Duration.ofMillis(20));
    }
}
