// aiot-common/src/main/java/com/aiot/common/model/SessionKey.java
package com.aiot.common.model;

import java.util.Objects;

public record SessionKey(String scope, String clientId) {
    public SessionKey {
        Objects.requireNonNull(scope, "scope must not be null");
        Objects.requireNonNull(clientId, "clientId must not be null");
        if (scope.isBlank() || clientId.isBlank()) {
            throw new IllegalArgumentException("scope and clientId must not be blank");
        }
    }

    public String canonicalKey() {
        return scope + ":" + clientId;
    }
}
