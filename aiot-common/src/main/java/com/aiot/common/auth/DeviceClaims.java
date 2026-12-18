// aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java
package com.aiot.common.auth;

import java.time.Instant;
import java.util.Objects;

/** 短期设备 JWT 的声明。`endpointId` 对应 JWT 的 `sub`。 */
public record DeviceClaims(
    String endpointId,
    String scope,
    String productId,
    String productRevision,
    long aclVersion,
    String jti,
    Instant expiresAt
) {
    public DeviceClaims {
        Objects.requireNonNull(endpointId, "endpointId");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(productId, "productId");
        Objects.requireNonNull(productRevision, "productRevision");
        Objects.requireNonNull(jti, "jti");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }
}
