// aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DisconnectReason;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;

import java.util.HashMap;
import java.util.Map;

/** 仅负责生命周期。PUBLISH 由连接直接投递给自己的匿名子 Actor。 */
public final class SessionSupervisor extends AbstractBehavior<SessionSupervisor.Command> {

    public sealed interface Command permits OpenSession, SessionStopped {}

    public record OpenSession(SessionContext session, SessionActor.OutboundFrameSink sink) implements Command {}

    private record SessionStopped(SessionKey key, ActorRef<SessionActor.Command> ref) implements Command {}

    private record ActiveSession(SessionContext session, ActorRef<SessionActor.Command> ref,
                                 SessionActor.OutboundFrameSink sink) {}

    private final SessionServices services;
    private final Map<SessionKey, ActiveSession> sessions = new HashMap<>();

    public static Behavior<Command> create(SessionServices services) {
        return Behaviors.setup(ctx -> new SessionSupervisor(ctx, services));
    }

    private SessionSupervisor(ActorContext<Command> context, SessionServices services) {
        super(context);
        this.services = services;
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(OpenSession.class, this::onOpenSession)
            .onMessage(SessionStopped.class, this::onSessionStopped)
            .build();
    }

    private Behavior<Command> onOpenSession(OpenSession msg) {
        SessionContext session = msg.session();
        SessionKey key = session.sessionKey();
        ActiveSession existing = sessions.get(key);
        if (existing != null) {
            SessionContext current = existing.session();
            // 目录可能重复给出相同 epoch。以发起注册时的本地序号破平局，不按回调到达顺序。
            if (session.epoch() < current.epoch()
                || (session.epoch() == current.epoch() && session.registrationOrder() <= current.registrationOrder())) {
                msg.sink().closeConnection(DisconnectReason.SUPERSEDED);
                if (!session.connectionId().equals(current.connectionId())) {
                    services.unregister(session);
                }
                return this;
            }
            existing.ref().tell(new SessionActor.DisconnectRequested(current, DisconnectReason.SUPERSEDED));
            existing.sink().closeConnection(DisconnectReason.SUPERSEDED);
        }
        ActorRef<SessionActor.Command> ref = getContext().spawnAnonymous(
            SessionActor.create(session, services, msg.sink())
        );
        getContext().watchWith(ref, new SessionStopped(key, ref));
        sessions.put(key, new ActiveSession(session, ref, msg.sink()));
        return this;
    }

    private Behavior<Command> onSessionStopped(SessionStopped msg) {
        ActiveSession active = sessions.get(msg.key());
        if (active != null && active.ref().equals(msg.ref())) {
            sessions.remove(msg.key());
        }
        return this;
    }
}
