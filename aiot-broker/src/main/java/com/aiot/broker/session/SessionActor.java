// aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java
package com.aiot.broker.session;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DeliveryOutcome;
import com.aiot.contract.v1.DeliveryResult;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.PostStop;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * 一条连接对应一个 SessionActor，连接结束即销毁，不保留任何跨连接状态。
 * 启动时写上线事件，停止时写带原因码的下线事件并清除目录归属。
 */
public final class SessionActor extends AbstractBehavior<SessionActor.Command> {

    private static final Logger log = LoggerFactory.getLogger(SessionActor.class);

    public sealed interface Command permits InboundPublish, Persisted, DisconnectRequested,
        DeliverDownlink, DownlinkPubAck, DownlinkWriteFailed {}

    public record DeliverDownlink(
        String deliveryId,
        String messageId,
        int qos,
        String topic,
        byte[] payload,
        long deadlineNanos
    ) implements Command {}

    public record DownlinkPubAck(int packetId) implements Command {}

    public record DownlinkWriteFailed(int packetId, String reason) implements Command {}

    /** 本连接内独立的准入票号；MQTT Packet ID 可重用，不能拿来索引额度。 */
    public record Delivery(long ticket, Integer packetId, long deadlineNanos) {
        public boolean expired() {
            return System.nanoTime() - deadlineNanos >= 0;
        }
    }

    public record InboundPublish(
        SessionContext session,
        Delivery delivery,
        IngressPriority priority,
        String topic,
        boolean dup,
        Instant receivedAt,
        byte[] payload
    ) implements Command {}

    // pipeToSelf 只会投递给原 ActorRef；不能按设备键重新路由 Kafka 回调。
    private record Persisted(long rxSeq, Delivery delivery, boolean success) implements Command {}

    public record DisconnectRequested(SessionContext session, DisconnectReason reason) implements Command {}

    /** 每个实例永久绑定一个 SessionContext 和一个 Channel，closeConnection 必须幂等。 */
    public interface OutboundFrameSink {
        void opened(ActorRef<Command> ref);
        boolean isOpen();
        boolean isWritable();
        void complete(Delivery delivery, boolean success);
        boolean publishDownlink(int packetId, int qos, String topic, byte[] payload);
        void closeConnection(DisconnectReason reason);
    }

    private final SessionContext session;
    private final SessionServices services;
    private final OutboundFrameSink outboundSink;
    private final OrderedAckTracker<Delivery> ackTracker;
    private final DownlinkTracker downlinkTracker = new DownlinkTracker();
    private final Map<Integer, PendingDownlink> downlinks = new HashMap<>();
    private long qos0Seq = 0L;

    private record PendingDownlink(String deliveryId, String messageId, int qos, long deadlineNanos) {}
    // 未经 DisconnectRequested 就被停止，只可能是 Broker 进程退出
    private DisconnectReason closeReason = DisconnectReason.BROKER_SHUTDOWN;

    public static Behavior<Command> create(SessionContext session, SessionServices services, OutboundFrameSink sink) {
        return Behaviors.setup(ctx -> new SessionActor(ctx, session, services, sink));
    }

    private SessionActor(
        ActorContext<Command> context,
        SessionContext session,
        SessionServices services,
        OutboundFrameSink outboundSink
    ) {
        super(context);
        this.session = session;
        this.services = services;
        this.outboundSink = outboundSink;
        this.ackTracker = new OrderedAckTracker<>(services.maxInFlightPerSession());
        publishSessionEvent(
            baseEvent(SessionEventType.ONLINE)
                .setRemoteAddress(session.remoteAddress())
                .setKeepAliveSeconds(session.keepAliveSeconds())
                .build()
        );
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(InboundPublish.class, this::onInboundPublish)
            .onMessage(Persisted.class, this::onPersisted)
            .onMessage(DisconnectRequested.class, this::onDisconnect)
            .onMessage(DeliverDownlink.class, this::onDeliverDownlink)
            .onMessage(DownlinkPubAck.class, this::onDownlinkPubAck)
            .onMessage(DownlinkWriteFailed.class, this::onDownlinkWriteFailed)
            .onSignal(PostStop.class, signal -> onPostStop())
            .build();
    }

    private Behavior<Command> onInboundPublish(InboundPublish msg) {
        if (!session.equals(msg.session()) || !outboundSink.isOpen()) {
            return this;
        }
        Delivery delivery = msg.delivery();
        if (delivery.expired()) {
            if (delivery.packetId() == null) {
                outboundSink.complete(delivery, false);
                return this;
            }
            return closeAndStop(DisconnectReason.PERSIST_FAILED);
        }
        boolean qos1 = delivery.packetId() != null;
        long rxSeq;
        if (qos1) {
            try {
                rxSeq = ackTracker.register(delivery);
            } catch (IllegalStateException windowFull) {
                return closeAndStop(DisconnectReason.PROTOCOL_ERROR);
            }
        } else {
            // QoS 0 没有 PUBACK，用负序号与 QoS 1 的确认序列区分
            rxSeq = --qos0Seq;
        }

        RawIngressEvent event = new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            session.sessionKey().scope(),
            session.endpointId(),
            session.epoch(),
            rxSeq,
            msg.priority(),
            msg.topic(),
            qos1 ? 1 : 0,
            msg.dup(),
            delivery.packetId(),
            msg.receivedAt(),
            msg.payload(),
            session.productId(),
            session.productRevision(),
            session.connectionId(),
            delivery.deadlineNanos()
        );

        try {
            getContext().pipeToSelf(services.ingress().publish(event),
                (receipt, error) -> new Persisted(rxSeq, delivery, error == null && receipt != null));
        } catch (RuntimeException rejected) {
            return onPersisted(new Persisted(rxSeq, delivery, false));
        }
        return this;
    }

    private Behavior<Command> onPersisted(Persisted msg) {
        if (!outboundSink.isOpen()) return this;
        if (msg.delivery().expired()) {
            if (msg.rxSeq() <= 0) {
                outboundSink.complete(msg.delivery(), false);
                return this;
            }
            return closeAndStop(DisconnectReason.PERSIST_FAILED);
        }
        if (msg.rxSeq() <= 0) {
            outboundSink.complete(msg.delivery(), msg.success());
        } else if (!msg.success()) {
            return closeAndStop(DisconnectReason.PERSIST_FAILED);
        } else {
            for (Delivery ready : ackTracker.markPersisted(msg.rxSeq())) {
                if (ready.expired()) return closeAndStop(DisconnectReason.PERSIST_FAILED);
                outboundSink.complete(ready, true);
            }
        }
        return this;
    }

    private Behavior<Command> onDeliverDownlink(DeliverDownlink msg) {
        if (!outboundSink.isOpen() || System.nanoTime() > msg.deadlineNanos()) {
            publishResult(msg.deliveryId(), msg.messageId(), msg.qos(), DeliveryOutcome.NOT_DELIVERED, false, "");
            return this;
        }
        if (!outboundSink.isWritable()) {
            publishResult(msg.deliveryId(), msg.messageId(), msg.qos(), DeliveryOutcome.NOT_DELIVERED, false, "not-writable");
            return this;
        }
        if (msg.qos() == 0) {
            boolean written = outboundSink.publishDownlink(0, 0, msg.topic(), msg.payload());
            publishResult(msg.deliveryId(), msg.messageId(), 0,
                written ? DeliveryOutcome.SENT_UNCONFIRMED : DeliveryOutcome.WRITE_FAILED, false, "");
            return this;
        }
        int packetId;
        try {
            packetId = downlinkTracker.acquire();
        } catch (IllegalStateException exhausted) {
            publishResult(msg.deliveryId(), msg.messageId(), 1, DeliveryOutcome.NOT_DELIVERED, false, "packet-ids-exhausted");
            return this;
        }
        if (!outboundSink.publishDownlink(packetId, 1, msg.topic(), msg.payload())) {
            downlinkTracker.release(packetId);
            publishResult(msg.deliveryId(), msg.messageId(), 1, DeliveryOutcome.WRITE_FAILED, false, "");
            return this;
        }
        downlinks.put(packetId, new PendingDownlink(msg.deliveryId(), msg.messageId(), 1, msg.deadlineNanos()));
        return this;
    }

    private Behavior<Command> onDownlinkPubAck(DownlinkPubAck msg) {
        PendingDownlink pending = downlinks.remove(msg.packetId());
        if (pending == null) return this;
        downlinkTracker.release(msg.packetId());
        boolean late = System.nanoTime() > pending.deadlineNanos();
        publishResult(pending.deliveryId(), pending.messageId(), pending.qos(), DeliveryOutcome.PUBACKED, late, "");
        return this;
    }

    private Behavior<Command> onDownlinkWriteFailed(DownlinkWriteFailed msg) {
        PendingDownlink pending = downlinks.remove(msg.packetId());
        if (pending == null) return this;
        downlinkTracker.release(msg.packetId());
        publishResult(pending.deliveryId(), pending.messageId(), pending.qos(), DeliveryOutcome.WRITE_FAILED, false, msg.reason());
        return this;
    }

    private void publishResult(
        String deliveryId, String messageId, int qos, DeliveryOutcome outcome, boolean late, String reason
    ) {
        DeliveryResult result = DeliveryResult.newBuilder()
            .setDeliveryId(deliveryId)
            .setMessageId(messageId)
            .setScope(session.sessionKey().scope())
            .setEndpointId(session.endpointId())
            .setOutcome(outcome)
            .setQos(qos)
            .setOccurredAtMs(System.currentTimeMillis())
            .setReason(reason == null ? "" : reason)
            .setLate(late)
            .build();
        try {
            services.results().publish(result).whenComplete((ok, err) -> {
                if (err != null) log.error("Delivery result write failed: {}", deliveryId, err);
            });
        } catch (RuntimeException rejected) {
            log.error("Delivery result write rejected: {}", deliveryId, rejected);
        }
    }

    private Behavior<Command> onDisconnect(DisconnectRequested msg) {
        if (!session.equals(msg.session())) {
            return this;
        }
        return closeAndStop(msg.reason());
    }

    private Behavior<Command> closeAndStop(DisconnectReason reason) {
        closeReason = reason;
        return Behaviors.stopped();
    }

    private Behavior<Command> onPostStop() {
        downlinks.forEach((packetId, pending) ->
            publishResult(pending.deliveryId(), pending.messageId(), pending.qos(),
                DeliveryOutcome.UNACKED_ON_DISCONNECT, false, ""));
        downlinks.clear();
        outboundSink.closeConnection(closeReason);
        publishSessionEvent(baseEvent(SessionEventType.OFFLINE).setReason(closeReason).build());
        services.unregister(session);
        return this;
    }

    private SessionEvent.Builder baseEvent(SessionEventType type) {
        return SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(type)
            .setScope(session.sessionKey().scope())
            .setEndpointId(session.endpointId())
            .setEpoch(session.epoch())
            .setConnectionId(ByteString.copyFrom(IdGenerator.toBytes(session.connectionId())))
            .setNodeId(services.node().nodeId())
            .setBootId(services.node().bootId())
            .setOccurredAtMs(System.currentTimeMillis());
    }

    private void publishSessionEvent(SessionEvent event) {
        try {
            services.events().publish(event).whenComplete((ok, err) -> {
                if (err != null) log.error("Session event write failed: {}", event.getType(), err);
            });
        } catch (RuntimeException rejected) {
            log.error("Session event write rejected: {}", event.getType(), rejected);
        }
    }
}
