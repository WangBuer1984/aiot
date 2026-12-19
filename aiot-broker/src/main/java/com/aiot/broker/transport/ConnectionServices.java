// aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java
package com.aiot.broker.transport;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.cluster.RevocationCheck;
import com.aiot.broker.cluster.SelfProtection;
import com.aiot.broker.grpc.NodeClient;
import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.auth.DeviceJwtVerifier;
import org.apache.pekko.actor.typed.ActorRef;

import java.time.Clock;

/** 每条连接的 Handler 共享的依赖。 */
public record ConnectionServices(
    BrokerNettyConfig config,
    DeviceJwtVerifier verifier,
    RevocationCheck revocations,
    SessionDirectory directory,
    ActorRef<SessionSupervisor.Command> supervisor,
    Clock clock,
    IngressBudget budget,
    NodeIdentity node,
    NodeClient nodeClient,
    SelfProtection selfProtection
) {}
