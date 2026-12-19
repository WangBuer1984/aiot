// aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionServices;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.session.SessionTestKit;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingIngress;
import com.aiot.broker.transport.MqttTestClient.ReceivedPublish;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.X509Bundle;
import org.apache.pekko.actor.typed.ActorSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MqttBrokerTest {

    private static final String TELEMETRY_TOPIC = "aiot/v1/prod/tbox-017/up/telemetry";

    private final RecordingIngress ingress = new RecordingIngress();
    private final RecordingEvents events = new RecordingEvents();
    private final InMemoryDirectory directory = new InMemoryDirectory();
    private final Set<String> revokedEndpoints = ConcurrentHashMap.newKeySet();

    private DeviceJwtIssuer issuer;
    private ActorSystem<SessionSupervisor.Command> system;
    private ConnectionServices services;
    private MqttBrokerServer server;
    private int port;

    @BeforeEach
    void startBroker() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = generator.generateKeyPair();
        issuer = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate());
        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("k1", (ECPublicKey) keyPair.getPublic()));

        system = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(ingress, events, new SessionTestKit.RecordingResults(), directory, SessionTestKit.NODE, 16)),
            "mqtt-broker-test"
        );
        services = new ConnectionServices(
            BrokerNettyConfig.defaults("127.0.0.1", 0),
            verifier,
            (endpointId, jti) -> revokedEndpoints.contains(endpointId),
            directory,
            system,
            Clock.systemUTC(),
            IngressBudget.defaults(16),
            SessionTestKit.NODE,
            SessionTestKit.NOOP_NODE_CLIENT,
            SessionTestKit.NOOP_SELF_PROTECTION
        );
        server = new MqttBrokerServer(services, null);
        port = server.start();
    }

    @AfterEach
    void stopBroker() {
        server.close();
        system.terminate();
    }

    @Test
    void acceptsValidJwtAndAcknowledgesQos1UplinkAfterItIsPersisted() throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect("tbox-017", token("tbox-017"), 60));
            MqttConnAckMessage connAck = client.expect(MqttConnAckMessage.class);
            assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, connAck.variableHeader().connectReturnCode());
            assertFalse(connAck.variableHeader().isSessionPresent());

            byte[] frame = {0x23, 0x23, 0x01, 0x7F};
            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-017/up/reply", MqttQoS.AT_LEAST_ONCE, 41, frame));
            assertEquals(41, client.expect(MqttPubAckMessage.class).variableHeader().messageId());

            RawIngressEvent uplink = ingress.take();
            assertEquals(IngressPriority.CONTROL, uplink.priority());
            assertEquals("prod", uplink.scope());
            assertEquals("prod:tbox-017", uplink.partitionKey());
            assertEquals("tbox-017", uplink.endpointId());
            assertEquals(1001L, uplink.epoch());
            assertEquals("tbox-m1", uplink.productId());
            assertEquals("tbox-m1-r3", uplink.productRevision());
            assertEquals(directory.registeredIds.getFirst(), uplink.connectionId());
            assertTrue(uplink.deadlineNanos() - System.nanoTime() > 0);
            assertArrayEquals(frame, uplink.payload());

            SessionEvent online = events.take();
            assertEquals(SessionEventType.ONLINE, online.getType());
            assertEquals(uplink.connectionId(), IdGenerator.fromBytes(online.getConnectionId().toByteArray()));
            assertEquals(1001L, online.getEpoch());
            assertEquals(60, online.getKeepAliveSeconds());
            assertTrue(online.getRemoteAddress().startsWith("127.0.0.1:"));
        }
    }

    @Test
    void refusesPersistentSessionsAndWillsBeforeRegistration() throws Exception {
        for (boolean will : List.of(false, true)) {
            try (MqttTestClient client = new MqttTestClient(port)) {
                var connect = MqttMessageBuilders.connect().protocolVersion(MqttVersion.MQTT_3_1_1)
                    .clientId("tbox-017").keepAlive(60).username("tbox-017").password(token("tbox-017"))
                    .cleanSession(will);
                if (will) connect.willFlag(true).willTopic(TELEMETRY_TOPIC).willMessage("lost");
                client.send(connect.build());
                assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED,
                    client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode());
                assertTrue(client.awaitClosedByServer());
            }
        }
        assertTrue(directory.registered.isEmpty());
    }

    @Test
    void byteDripWithoutConnectIsClosedByTheAbsoluteDeadline() throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.sendRaw(new byte[]{0x10}); // CONNECT 固定头，永远不补齐
            assertTrue(client.awaitClosedByServer(12, TimeUnit.SECONDS));
        }
    }

    @Test
    void retainedMessagesAreProtocolErrorsEvenForTimeSync() throws Exception {
        for (String topic : List.of(TELEMETRY_TOPIC, "aiot/v1/prod/tbox-017/up/time")) {
            try (MqttTestClient client = connected("tbox-017")) {
                client.send(MqttMessageBuilders.publish().topicName(topic).qos(MqttQoS.AT_MOST_ONCE)
                    .retained(true).payload(Unpooled.wrappedBuffer(new byte[8])).build());
                assertTrue(client.awaitClosedByServer());
                assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
                assertNull(client.poll(10));
            }
        }
        assertTrue(ingress.events.isEmpty());
    }

    @Test
    void rejectsConnectWithoutUsableJwt() throws Exception {
        String expired = issuer.issue(claims("tbox-017", Instant.now().minusSeconds(1)));

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", null, 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", "garbage", 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", expired, 60));
        assertTrue(events.events.isEmpty(), "rejected connects must not produce session events");
    }

    @Test
    void rejectsRevokedEndpointAndClientIdThatDiffersFromJwtSubject() throws Exception {
        revokedEndpoints.add("tbox-revoked");

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED, connectReturnCode("tbox-revoked", token("tbox-revoked"), 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED, connectReturnCode("tbox-018", token("tbox-017"), 60));
    }

    @Test
    void rejectsKeepAliveOutsideConfiguredBoundsAndUnsupportedProtocolVersion() throws Exception {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, connectReturnCode("tbox-017", token("tbox-017"), 5));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, connectReturnCode("tbox-017", token("tbox-017"), 3600));

        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect(MqttVersion.MQTT_5, "tbox-017", token("tbox-017"), 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertTrue(client.awaitClosedByServer());
        }
    }

    @Test
    void refusesNewConnectionsWhileSessionDirectoryIsUnavailable() throws Exception {
        directory.available = false;

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE, connectReturnCode("tbox-017", token("tbox-017"), 60));
    }

    @Test
    void processesPacketsPipelinedBehindConnectOnceTheDirectoryAnswers() throws Exception {
        directory.gate = new CompletableFuture<>();
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(
                MqttTestClient.connect("tbox-017", token("tbox-017"), 60),
                MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 9, new byte[]{1})
            );
            assertNull(client.poll(300), "nothing may be answered before the directory registration completes");

            directory.gate.complete(null);

            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertEquals(9, client.expect(MqttPubAckMessage.class).variableHeader().messageId());
        }
    }

    @Test
    void disconnectsEndpointPublishingOutsideItsOwnNamespace() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-018/up/telemetry", MqttQoS.AT_LEAST_ONCE, 1, new byte[]{1}));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.NOT_AUTHORIZED, takeOffline().getReason());
            assertTrue(ingress.events.isEmpty());
        }
    }

    @Test
    void disconnectsOnQos2Publish() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.EXACTLY_ONCE, 1, new byte[]{1}));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
        }
    }

    @Test
    void disconnectsOnFrameLargerThanTheConfiguredLimit() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            byte[] oversized = new byte[services.config().maxMqttFrameBytes() + 1];
            client.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 1, oversized));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
            assertTrue(ingress.events.isEmpty());
        }
    }

    @Test
    void ignoresSecondConnectPipelinedBehindARejectedOne() throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(
                MqttTestClient.connect("tbox-017", "garbage", 60),
                MqttTestClient.connect("tbox-017", token("tbox-017"), 60)
            );

            assertEquals(
                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertTrue(client.awaitClosedByServer());
            assertNull(client.poll(200));
            assertTrue(directory.registered.isEmpty());
            assertTrue(events.events.isEmpty());
        }
    }

    @Test
    void grantsSubscriptionsOnlyInsideOwnDownNamespaceAndAnswersUnsubscribeAndPing() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttMessageBuilders.subscribe()
                .messageId(3)
                .addSubscription(MqttQoS.AT_LEAST_ONCE, "aiot/v1/prod/tbox-017/down/#")
                .addSubscription(MqttQoS.EXACTLY_ONCE, "aiot/v1/prod/tbox-017/down/reply")
                .addSubscription(MqttQoS.AT_MOST_ONCE, "aiot/v1/prod/tbox-017/down/time")
                .addSubscription(MqttQoS.AT_LEAST_ONCE, "aiot/v1/prod/+/down/#")
                .build());
            MqttSubAckMessage subAck = client.expect(MqttSubAckMessage.class);
            assertEquals(3, subAck.variableHeader().messageId());
            assertEquals(List.of(1, 1, 0, 0x80), subAck.payload().grantedQoSLevels());

            client.send(MqttMessageBuilders.unsubscribe().messageId(4).addTopicFilter("aiot/v1/prod/tbox-017/down/#").build());
            assertEquals(4, client.expect(MqttUnsubAckMessage.class).variableHeader().messageId());

            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0)));
            assertEquals(MqttMessageType.PINGRESP, client.expect(MqttMessage.class).fixedHeader().messageType());
        }
    }

    @Test
    void answersQos0TimeSyncLocallyWithoutWritingToKafka() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            long t1 = System.currentTimeMillis();
            client.send(MqttTestClient.publish(
                "aiot/v1/prod/tbox-017/up/time", MqttQoS.AT_MOST_ONCE, 0, ByteBuffer.allocate(8).putLong(t1).array()
            ));

            ReceivedPublish reply = client.expect(ReceivedPublish.class);
            assertEquals("aiot/v1/prod/tbox-017/down/time", reply.topic());
            ByteBuffer timestamps = ByteBuffer.wrap(reply.payload());
            assertEquals(24, timestamps.remaining());
            assertEquals(t1, timestamps.getLong());
            long t2 = timestamps.getLong();
            long t3 = timestamps.getLong();
            assertTrue(t2 >= t1 && t3 >= t2);
            assertTrue(ingress.events.isEmpty(), "time sync must bypass Kafka");
        }
    }

    @Test
    void reportsNormalDisconnectAndClearsDirectoryEntry() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0)));

            assertTrue(client.awaitClosedByServer());
            SessionEvent offline = takeOffline();
            assertEquals(DisconnectReason.NORMAL_DISCONNECT, offline.getReason());
            assertEquals(1001L, offline.getEpoch());
            awaitUnregistered("prod:tbox-017@1001");
        }
    }

    @Test
    void reportsConnectionLostWhenThePeerDropsWithoutDisconnect() throws Exception {
        MqttTestClient client = connected("tbox-017");
        client.close();

        assertEquals(DisconnectReason.CONNECTION_LOST, takeOffline().getReason());
    }

    @Test
    void secondConnectionOfTheSameEndpointClosesTheFirst() throws Exception {
        try (MqttTestClient first = connected("tbox-017"); MqttTestClient second = connected("tbox-017")) {
            assertTrue(first.awaitClosedByServer());
            SessionEvent offline = takeOffline();
            assertEquals(DisconnectReason.SUPERSEDED, offline.getReason());
            assertEquals(1001L, offline.getEpoch());

            second.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 5, new byte[]{1}));
            assertEquals(5, second.expect(MqttPubAckMessage.class).variableHeader().messageId());
            assertEquals(1002L, ingress.take().epoch());
        }
    }

    @Test
    void formatsRemoteAddressWithBracketsAroundIpv6() throws Exception {
        assertEquals(
            "10.0.0.8:50123",
            MqttConnectionHandler.formatRemoteAddress(new InetSocketAddress(InetAddress.getByName("10.0.0.8"), 50123))
        );
        assertEquals(
            "[2001:db8:0:0:0:0:0:17]:50123",
            MqttConnectionHandler.formatRemoteAddress(new InetSocketAddress(InetAddress.getByName("2001:db8::17"), 50123))
        );
    }

    @Test
    void servesMqttOverTls() throws Exception {
        X509Bundle ca = new CertificateBuilder().subject("CN=aiot-test-ca").setIsCertificateAuthority(true).buildSelfSigned();
        X509Bundle leaf = new CertificateBuilder().subject("CN=localhost").addSanIpAddress("127.0.0.1").buildIssuedBy(ca);
        SslContext serverTls = SslContextBuilder.forServer(leaf.toKeyManagerFactory()).build();
        SslContext clientTls = SslContextBuilder.forClient().trustManager(ca.toTrustManagerFactory()).build();

        try (MqttBrokerServer tlsServer = new MqttBrokerServer(services, serverTls)) {
            int tlsPort = tlsServer.start();
            try (MqttTestClient client = new MqttTestClient(tlsPort, clientTls)) {
                client.send(MqttTestClient.connect("tbox-017", token("tbox-017"), 60));
                assertEquals(
                    MqttConnectReturnCode.CONNECTION_ACCEPTED,
                    client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
                );
            }
        }
    }

    private MqttTestClient connected(String clientId) throws Exception {
        MqttTestClient client = new MqttTestClient(port);
        client.send(MqttTestClient.connect(clientId, token(clientId), 60));
        assertEquals(
            MqttConnectReturnCode.CONNECTION_ACCEPTED,
            client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
        );
        return client;
    }

    private MqttConnectReturnCode connectReturnCode(String clientId, String jwt, int keepAlive) throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect(clientId, jwt, keepAlive));
            MqttConnectReturnCode code = client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode();
            assertTrue(client.awaitClosedByServer(), "a refused connection must be closed by the broker");
            return code;
        }
    }

    private SessionEvent takeOffline() throws InterruptedException {
        SessionEvent event = events.take();
        while (event.getType() != SessionEventType.OFFLINE) {
            event = events.take();
        }
        return event;
    }

    private void awaitUnregistered(String entry) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!directory.unregistered.contains(entry) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(directory.unregistered.contains(entry), "expected unregister of " + entry);
    }

    private String token(String endpointId) {
        return issuer.issue(claims(endpointId, Instant.now().plusSeconds(3600)));
    }

    private static DeviceClaims claims(String endpointId, Instant expiresAt) {
        return new DeviceClaims(endpointId, "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-" + endpointId, expiresAt);
    }
}
