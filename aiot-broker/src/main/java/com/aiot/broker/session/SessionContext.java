// aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;
import java.util.UUID;

/** 一条已通过鉴权并取得连接代次的连接。身份字段全部来自 JWT，不来自载荷。 */
public record SessionContext(
    SessionKey sessionKey,
    long epoch,
    UUID connectionId,
    long registrationOrder,
    String productId,
    String productRevision,
    String remoteAddress,
    int keepAliveSeconds,
    boolean directoryHadPreviousOwner
) {
    public SessionContext(
        SessionKey sessionKey,
        long epoch,
        UUID connectionId,
        long registrationOrder,
        String productId,
        String productRevision,
        String remoteAddress,
        int keepAliveSeconds
    ) {
        this(sessionKey, epoch, connectionId, registrationOrder, productId, productRevision, remoteAddress, keepAliveSeconds, true);
    }

    public String endpointId() {
        return sessionKey.clientId();
    }
}
