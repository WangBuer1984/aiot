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
     * 归属判定优先使用目录返回的接管关系：若 incoming 的 previousConnectionId 指向 current，
     * 说明 incoming 已经从目录接管了 current，即使 epoch 因 Redis 回滚更低也以它为准。
     * 两者都没有接管关系时，才退回 epoch 与本地注册序号。
     */
    private static boolean takesOver(SessionContext incoming, SessionContext current) {
        if (!incoming.previousConnectionId().isEmpty()
            && incoming.previousConnectionId().equals(current.connectionId().toString())) {
            return true;
        }
        if (!current.previousConnectionId().isEmpty()
            && current.previousConnectionId().equals(incoming.connectionId().toString())) {
            return false;
        }
        return incoming.epoch() > current.epoch()
            || (incoming.epoch() == current.epoch() && incoming.registrationOrder() > current.registrationOrder());
    }

    /** 只读查询，供 gRPC 派发线程使用；sessions 是并发 Map，读到的上下文不会是半成品。 */
    public Optional<SessionContext> lookup(SessionKey key) {
        ActiveSession active = sessions.get(key);
        return active == null ? Optional.empty() : Optional.of(active.session());
    }

    private Behavior<Command> onSessionStopped(SessionStopped msg) {
        ActiveSession active = sessions.get(msg.key());
        if (active != null && active.ref().equals(msg.ref())) {
            sessions.remove(msg.key());
        }
        return this;
    }
}
