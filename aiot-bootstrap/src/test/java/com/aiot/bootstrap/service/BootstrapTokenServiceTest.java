// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapTokenServiceTest.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.common.auth.DeviceJwtVerifier;
import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class BootstrapTokenServiceTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    @Test
    void issuesJitteredTokenAndPublishesPublicKey() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();

        RedisClient redis = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        try (var connection = redis.connect()) {
            JwtKeyPublisher publisher = new JwtKeyPublisher(redis);
            BootstrapTokenService service = new BootstrapTokenService(
                "k1", (java.security.interfaces.ECPrivateKey) pair.getPrivate(),
                (java.security.interfaces.ECPublicKey) pair.getPublic(),
                Duration.ofHours(24), Duration.ofHours(2), publisher);

            Instant now = Instant.parse("2026-12-19T00:00:00Z");
            DeviceRecord device = new DeviceRecord("tbox-017", "p1", "r1", "prod", true);
            String token = service.issue(device, now).jwt();

            DeviceJwtVerifier verifier = new DeviceJwtVerifier();
            verifier.replaceKeys(java.util.Map.of("k1", (java.security.interfaces.ECPublicKey) pair.getPublic()));
            var claims = verifier.verify(token, now);
            assertEquals("tbox-017", claims.endpointId());
            assertEquals("p1", claims.productId());
            long seconds = claims.expiresAt().getEpochSecond() - now.getEpochSecond();
            assertTrue(seconds >= 22 * 3600 && seconds <= 26 * 3600, "jitter window: " + seconds);

            String second = service.issue(device, now).jwt();
            var secondClaims = verifier.verify(second, now);
            assertNotEquals(claims.jti(), secondClaims.jti());
            assertNotEquals(claims.expiresAt(), secondClaims.expiresAt());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (connection.sync().hkeys("aiot:jwt:keys").size() != 1 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(1, connection.sync().hkeys("aiot:jwt:keys").size());
        } finally {
            redis.shutdown();
        }
    }
}