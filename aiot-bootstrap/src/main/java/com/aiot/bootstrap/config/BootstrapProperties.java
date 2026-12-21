// aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapProperties.java
package com.aiot.bootstrap.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;

/** 接入调度配置：入口池、JWT 签发、Redis 与换票参数。 */
@ConfigurationProperties("aiot.bootstrap")
public record BootstrapProperties(
    List<String> entryHosts,
    Duration jwtTtl,
    Duration jwtJitter,
    String jwtKid,
    String jwtPrivateKey,
    String jwtPublicKey,
    String redisUri,
    int keepAliveSeconds,
    long retryAfterMs,
    long jitterMs,
    Duration cacheTtl
) {}
