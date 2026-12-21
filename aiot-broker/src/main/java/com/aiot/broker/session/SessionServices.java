// aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java
package com.aiot.broker.session;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.ingress.DeliveryResultPublisher;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.SessionEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public record SessionServices(
    IngressPublisher ingress,
    SessionEventPublisher events,
    DeliveryResultPublisher results,
    SessionDirectory directory,
    NodeIdentity node,
    int maxInFlightPerSession,
    SessionRegistry registry
) {
    public SessionServices(
        IngressPublisher ingress,
        SessionEventPublisher events,
        DeliveryResultPublisher results,
        SessionDirectory directory,
        NodeIdentity node,
        int maxInFlightPerSession
    ) {
        this(ingress, events, results, directory, node, maxInFlightPerSession, new SessionRegistry());
    }
    private static final Logger log = LoggerFactory.getLogger(SessionServices.class);

    void unregister(SessionContext session) {
        try {
            directory.unregister(session.sessionKey(), session.epoch(), session.connectionId())
                .whenComplete((removed, error) -> {
                    if (error != null) log.warn("Directory unregister failed: {}", session.connectionId(), error);
                });
        } catch (RuntimeException error) {
            log.warn("Directory unregister rejected: {}", session.connectionId(), error);
        }
    }
}
