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

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** 仅负责生命周期。PUBLISH 由连接直接投递给自己的匿名子 Actor。 */
public final class SessionSupervisor extends AbstractBehavior<SessionSupervisor.Command> {

    public sealed interface Command permits OpenSession, SessionStopped {}

    public record OpenSession(SessionContext session, SessionActor.OutboundFrameSink sink) implements Command {}

    private record SessionStopped(SessionKey key, ActorRef<SessionActor.Command> ref) implements Command {}

    private record ActiveSession(SessionContext session, ActorRef<SessionActor.Command> ref,
                                 SessionActor.OutboundFrameSink sink) {}

    private final SessionServices services;
    private final Map<SessionKey, ActiveSession> sessions = new ConcurrentHashMap<>();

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
        // 连接可能在目录注册后、Actor 创建前就关闭；此时不能再生成会话，否则会留下没有 OFFLINE 的 ONLINE。
        if (!msg.sink().isOpen()) {
            services.unregister(session);
            return this;
        }
        ActiveSession existing = sessions.get(key);
        if (existing != null) {
            SessionContext current = existing.session();
            if (!takesOver(session, current)) {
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
        // 先把 ActorRef 交给连接，再让 Actor 运行：连接关闭时 channelInactive 才能找到它并投递停止指令
        msg.sink().opened(ref);
        getContext().watchWith(ref, new SessionStopped(key, ref));
        sessions.put(key, new ActiveSession(session, ref, msg.sink()));
        return this;
    }

    /**
     * 目录键丢失时新注册没有旧归属，此时它就是目录当前唯一归属，即使 epoch 因回滚更小也接管本地旧会话；
     * 其余情况按 epoch 与发起注册时的本地序号决定。
     */
    private static boolean takesOver(SessionContext incoming, SessionContext current) {
        if (!incoming.directoryHadPreviousOwner()) {
            return true;
        }
        return incoming.epoch() > current.epoch()
            || (incoming.epoch() == current.epoch() && incoming.registrationOrder() > current.registrationOrder());
    }

    private Behavior<Command> onSessionStopped(SessionStopped msg) {
        ActiveSession active = sessions.get(msg.key());
        if (active != null && active.ref().equals(msg.ref())) {
            sessions.remove(msg.key());
        }
        return this;
    }
}
