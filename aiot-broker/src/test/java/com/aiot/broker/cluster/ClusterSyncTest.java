// aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java
package com.aiot.broker.cluster;

import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.Clock;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class ClusterSyncTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    private static final Instant NOW = Instant.parse("2026-12-17T00:00:00Z");

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    @BeforeAll
    static void connect() {
        client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        connection = client.connect();
        redis = connection.sync();
    }

    @AfterAll
    static void disconnect() {
        connection.close();
        client.shutdown();
    }

    @BeforeEach
    void setUp() {
        redis.flushall();
    }

    @Test
    void heartbeatKeepsOneExpiringKeyPerNodeAndDetectsItsLoss() throws Exception {
        NodeRegistry registry = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15), "broker-a:9090");

        assertTrue(await(registry.beat()));
        assertEquals("boot-a1", redis.get("aiot:node:broker-a:hb"));
        long ttlMs = redis.pttl("aiot:node:broker-a:hb");
        assertTrue(ttlMs > 10_000 && ttlMs <= 15_000, "unexpected ttl " + ttlMs);
        assertTrue(redis.sismember("aiot:nodes", "broker-a:boot-a1"));
        assertTrue(await(registry.beat()));

        redis.del("aiot:node:broker-a:hb");
        assertFalse(await(registry.beat()), "a missing heartbeat must be reported");
        assertTrue(await(registry.beat()));

        assertEquals(1L, await(registry.resign()));
        assertNull(redis.get("aiot:node:broker-a:hb"));
    }

    @Test
    void lateResignationCannotDeleteTheNextBootsHeartbeat() throws Exception {
        NodeRegistry old = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15), "broker-a:9090");
        NodeRegistry current = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a2"), Duration.ofSeconds(15), "broker-a:9090");
        await(old.beat());
        await(current.beat());

        assertEquals(0L, await(old.resign()));
        assertEquals("boot-a2", redis.get("aiot:node:broker-a:hb"));
        assertTrue(redis.pttl("aiot:node:broker-a:hb") > 0);
        assertEquals(1L, await(current.resign()));
        assertEquals(0L, await(current.resign()));
    }

    @Test
    void restartedNodeDoesNotMistakeThePreviousBootForItsOwnHeartbeat() throws Exception {
        NodeRegistry previousBoot = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15), "broker-a:9090");
        NodeRegistry currentBoot = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a2"), Duration.ofSeconds(15), "broker-a:9090");
        await(previousBoot.beat());

        assertTrue(await(currentBoot.beat()));
        assertEquals("boot-a2", redis.get("aiot:node:broker-a:hb"));
        assertFalse(await(previousBoot.beat()));
    }

    @Test
    void revocationCacheHoldsOnlyEntriesThatHaveNotExpired() throws Exception {
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(3600).toEpochMilli(), "e:tbox-disabled");
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(3600).toEpochMilli(), "j:jti-stolen");
        redis.zadd("aiot:jwt:revoked", NOW.minusSeconds(1).toEpochMilli(), "e:tbox-expired-entry");
        RevocationCache cache = new RevocationCache(connection.async(), Clock.fixed(NOW, ZoneOffset.UTC));

        assertFalse(cache.isRevoked("tbox-disabled", "any"), "nothing is revoked before the first refresh");
        assertEquals(2, await(cache.refresh()));

        assertTrue(cache.isRevoked("tbox-disabled", "any"));
        assertTrue(cache.isRevoked("tbox-ok", "jti-stolen"));
        assertFalse(cache.isRevoked("tbox-expired-entry", "any"));
        assertFalse(cache.isRevoked("tbox-ok", "jti-ok"));
    }

    @Test
    void expiredRevocationsAreDroppedEvenWhenTheKeyWasPrunedAway() throws Exception {
        var clock = new MutableClock(NOW);
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(60).toEpochMilli(), "e:tbox-disabled");
        RevocationCache cache = new RevocationCache(connection.async(), clock);
        assertEquals(1, await(cache.refresh()));
        assertTrue(cache.isRevoked("tbox-disabled", "any"));

        // 运行手册的清理命令删掉最后一个过期成员后，Redis 会删除整个键
        clock.advance(java.time.Duration.ofSeconds(120));
        redis.del("aiot:jwt:revoked");
        assertEquals(0, await(cache.refresh()));
        assertFalse(cache.isRevoked("tbox-disabled", "any"), "expired revocation must not be frozen");
    }

    @Test
    void revocationSnapshotSurvivesALostRevocationKey() throws Exception {
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(3600).toEpochMilli(), "e:tbox-disabled");
        RevocationCache cache = new RevocationCache(connection.async(), Clock.fixed(NOW, ZoneOffset.UTC));
        assertEquals(1, await(cache.refresh()));
        assertTrue(cache.isRevoked("tbox-disabled", "any"));

        // Redis 故障切换丢了吊销键：不能把内存快照清空，否则被吊销终端立刻能重连
        redis.del("aiot:jwt:revoked");
        assertEquals(1, await(cache.refresh()));
        assertTrue(cache.isRevoked("tbox-disabled", "any"));
    }

    @Test
    void jwtKeyRefresherLoadsPublishedKeysAndKeepsThemWhenTheHashDisappears() throws Exception {
        KeyPair keyPair = newKeyPair();
        redis.hset("aiot:jwt:keys", "k1", EcKeys.toBase64(keyPair.getPublic()));
        redis.hset("aiot:jwt:keys", "broken", "not-a-key");
        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        JwtKeyRefresher refresher = new JwtKeyRefresher(connection.async(), verifier);
        DeviceClaims claims = new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", NOW.plusSeconds(60));
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate()).issue(claims);

        assertEquals(1, await(refresher.refresh()));
        assertEquals(claims, verifier.verify(token, NOW));

        redis.del("aiot:jwt:keys");
        assertEquals(0, await(refresher.refresh()));
        assertEquals(claims, verifier.verify(token, NOW));
    }

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) { this.now = now; }

        void advance(java.time.Duration by) { now = now.plus(by); }

        @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
        @Override public long millis() { return now.toEpochMilli(); }
    }
}
