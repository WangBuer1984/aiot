// aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
package com.aiot.broker;

import com.aiot.broker.config.BrokerProperties;
import com.aiot.broker.transport.MqttTestClient;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.EcKeys;
import com.aiot.common.id.IdGenerator;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** 用真实的 Valkey 与 Kafka 验证整条链路：JWT 建连、目录登记、分级首写、会话事件与停机清理。 */
@Testcontainers
@SpringBootTest
class BrokerApplicationTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.1.0");

    private static RedisClient redisClient;
    private static StatefulRedisConnection<String, String> redisConnection;
    private static DeviceJwtIssuer issuer;

    @Autowired
    BrokerRuntime runtime;

    @DynamicPropertySource
    static void brokerProperties(DynamicPropertyRegistry registry) throws Exception {
        String redisUri = "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379);
        redisClient = RedisClient.create(redisUri);
        redisConnection = redisClient.connect();

        // Broker 启动前必须已有公钥：这里模拟运维把 Bootstrap 的验签公钥发布到 Redis
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = generator.generateKeyPair();
        redisConnection.sync().hset("aiot:jwt:keys", "k1", EcKeys.toBase64(keyPair.getPublic()));
        issuer = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate());

        registry.add("aiot.broker.node-id", () -> "broker-it");
        registry.add("aiot.broker.mqtt-host", () -> "127.0.0.1");
        registry.add("aiot.broker.mqtt-port", () -> "0");
        registry.add("aiot.broker.tls-enabled", () -> "false");
        registry.add("aiot.broker.redis-uri", () -> redisUri);
        registry.add("aiot.broker.kafka-bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @AfterAll
    static void closeRedis() {
        redisConnection.close();
        redisClient.shutdown();
    }

    @Test
    void deviceConnectsWithJwtAndItsUplinkAndSessionEventsReachKafka() throws Exception {
        RedisCommands<String, String> redis = redisConnection.sync();
        assertNotNull(redis.get("aiot:node:broker-it:hb"), "node heartbeat must be written at startup");
        String bootId = redis.get("aiot:node:broker-it:hb");

        String jwt = issuer.issue(new DeviceClaims(
            "tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", Instant.now().plusSeconds(600)
        ));
        byte[] frame = {0x23, 0x23, 0x02, (byte) 0xFE};
        long epoch;
        UUID connectionId;

        try (MqttTestClient client = new MqttTestClient(runtime.mqttPort())) {
            client.send(MqttTestClient.connect("tbox-017", jwt, 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );

            Map<String, String> entry = redis.hgetall("aiot:session:prod:tbox-017");
            assertEquals("broker-it", entry.get("node"));
            assertEquals(bootId, entry.get("boot"));
            epoch = Long.parseLong(entry.get("epoch"));
            connectionId = UUID.fromString(entry.get("connectionId"));
            assertEquals(7, connectionId.version());
            assertTrue(redis.sismember("aiot:node:broker-it:" + bootId + ":sessions", "prod:tbox-017"));

            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-017/up/telemetry", MqttQoS.AT_LEAST_ONCE, 7, frame));
            assertEquals(7, client.expect(MqttPubAckMessage.class).variableHeader().messageId());

            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0)));
            assertTrue(client.awaitClosedByServer());
        }

        List<ConsumerRecord<String, byte[]>> telemetry = consume("aiot.ingress.telemetry.v1", "prod:tbox-017", 1);
        ConsumerRecord<String, byte[]> uplink = telemetry.getFirst();
        assertEquals("prod:tbox-017", uplink.key());
        assertArrayEquals(frame, uplink.value());
        assertEquals("uplink", header(uplink, "kind"));
        assertEquals("aiot/v1/prod/tbox-017/up/telemetry", header(uplink, "mqttTopic"));
        assertEquals(Long.toString(epoch), header(uplink, "epoch"));
        assertEquals("tbox-m1", header(uplink, "productId"));
        assertEquals("tbox-m1-r3", header(uplink, "productRevision"));
        assertArrayEquals(IdGenerator.toBytes(connectionId), uplink.headers().lastHeader("connectionId").value());

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tbox-017", 2);
        SessionEvent online = session(control, SessionEventType.ONLINE);
        SessionEvent offline = session(control, SessionEventType.OFFLINE);
        assertArrayEquals(IdGenerator.toBytes(connectionId), online.getConnectionId().toByteArray());
        assertEquals(online.getConnectionId(), offline.getConnectionId());
        assertNotEquals(online.getEventId(), offline.getEventId());
        assertEquals("session", header(control.get(0), "kind"));
        assertEquals("prod:tbox-017", control.get(0).key());
        assertEquals(SessionEventType.ONLINE, online.getType());
        assertEquals(epoch, online.getEpoch());
        assertEquals("broker-it", online.getNodeId());
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(epoch, offline.getEpoch());
        assertEquals(DisconnectReason.NORMAL_DISCONNECT, offline.getReason());

        assertEquals(Map.of("epoch", Long.toString(epoch)), awaitOwnerCleared(redis));
    }

    @Test
    void stoppingTheBrokerReportsRemainingSessionsAsBrokerShutdownAndRemovesItsHeartbeat() throws Exception {
        RedisCommands<String, String> redis = redisConnection.sync();
        BrokerRuntime second = new BrokerRuntime(properties("broker-it-2", false), new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        second.start();
        String jwt = issuer.issue(new DeviceClaims(
            "tbox-018", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-2", Instant.now().plusSeconds(600)
        ));

        try (MqttTestClient client = new MqttTestClient(second.mqttPort())) {
            client.send(MqttTestClient.connect("tbox-018", jwt, 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertNotNull(redis.get("aiot:node:broker-it-2:hb"));

            second.stop();

            assertTrue(client.awaitClosedByServer());
        }

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tbox-018", 2);
        SessionEvent offline = session(control, SessionEventType.OFFLINE);
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(DisconnectReason.BROKER_SHUTDOWN, offline.getReason());
        assertNull(redis.get("aiot:node:broker-it-2:hb"));
        assertFalse(redis.hgetall("aiot:session:prod:tbox-018").containsKey("node"));
    }

    @Test
    void refusesToStartWithTlsEnabledButNoCertificate() {
        BrokerRuntime misconfigured = new BrokerRuntime(properties("broker-it-3", true), new io.micrometer.core.instrument.simple.SimpleMeterRegistry());

        IllegalStateException failure = assertThrows(IllegalStateException.class, misconfigured::start);
        assertTrue(failure.getMessage().contains("tls-certificate"));
    }

    private static BrokerProperties properties(String nodeId, boolean tlsEnabled) {
        return new BrokerProperties(
            nodeId, "127.0.0.1", 0, tlsEnabled, "", "",
            "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379), Duration.ofSeconds(2),
            KAFKA.getBootstrapServers(), 1000, 131072, 30, 300, 64, 200, 200,
            Duration.ofSeconds(5), Duration.ofSeconds(15), Duration.ofSeconds(2), 0, "", 50000, 1000, 1073741824L, 200, 512, Duration.ofMillis(250)
        );
    }

    private static Map<String, String> awaitOwnerCleared(RedisCommands<String, String> redis) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        Map<String, String> entry = redis.hgetall("aiot:session:prod:tbox-017");
        while (entry.containsKey("node") && System.nanoTime() < deadline) {
            Thread.sleep(20);
            entry = redis.hgetall("aiot:session:prod:tbox-017");
        }
        return entry;
    }

    private static SessionEvent session(List<ConsumerRecord<String, byte[]>> records, SessionEventType type)
        throws Exception {
        for (ConsumerRecord<String, byte[]> record : records) {
            SessionEvent event = SessionEvent.parseFrom(record.value());
            assertArrayEquals(event.getEventId().toByteArray(), record.headers().lastHeader("eventId").value());
            if (event.getType() == type) {
                return event;
            }
        }
        throw new AssertionError("missing " + type);
    }

    private static List<ConsumerRecord<String, byte[]>> consume(String topic, String key, int expected) {
        Map<String, Object> config = Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
            ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName()
        );
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (key.equals(record.key())) {
                        records.add(record);
                    }
                });
            }
        }
        assertEquals(expected, records.size(), "records of " + key + " in " + topic);
        return records;
    }

    private static String header(ConsumerRecord<String, byte[]> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }
}
