// aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java
package com.aiot.broker.ingress;

import com.aiot.contract.v1.SessionEvent;

import java.util.concurrent.CompletableFuture;

public interface SessionEventPublisher {

    CompletableFuture<Void> publish(SessionEvent event);
}
