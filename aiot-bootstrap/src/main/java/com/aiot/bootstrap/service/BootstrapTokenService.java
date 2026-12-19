// aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapTokenService.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.id.IdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

/** 按设备档案签发短期 ES256 JWT，并把公钥发布到 Redis。 */
public class BootstrapTokenService {

    private static final Logger log = LoggerFactory.getLogger(BootstrapTokenService.class);

    private final String kid;
    private final DeviceJwtIssuer issuer;
    private final ECPublicKey publicKey;
    private final Duration ttl;
    private final Duration jitter;
    private final JwtKeyPublisher publisher;

    public BootstrapTokenService(
        String kid, ECPrivateKey privateKey, ECPublicKey publicKey,
        Duration ttl, Duration jitter, JwtKeyPublisher publisher
    ) {
        this.kid = kid;
        this.issuer = new DeviceJwtIssuer(kid, privateKey);
        this.publicKey = publicKey;
        this.ttl = ttl;
        this.jitter = jitter;
        this.publisher = publisher;
    }

    public record IssuedToken(String jwt, Instant expiresAt) {}

    public IssuedToken issue(DeviceRecord device, Instant now) {
        long jitterSeconds = jitter.isZero() ? 0
            : ThreadLocalRandom.current().nextLong(-jitter.toSeconds(), jitter.toSeconds() + 1);
        Instant expiresAt = now.plus(ttl).plusSeconds(jitterSeconds);
        DeviceClaims claims = new DeviceClaims(
            device.endpointId(), device.scope(), device.productId(), device.productRevision(),
            1L, IdGenerator.nextUuidV7().toString(), expiresAt);
        String token = issuer.issue(claims);
        publisher.publish(kid, publicKey).exceptionally(error -> {
            log.warn("JWT public key publish failed: {}", error.toString());
            return null;
        });
        return new IssuedToken(token, expiresAt);
    }
}