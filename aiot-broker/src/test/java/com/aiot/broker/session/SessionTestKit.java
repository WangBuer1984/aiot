// aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java
package com.aiot.broker.session;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.ingress.DeliveryResultPublisher;
import com.aiot.broker.cluster.SelfProtection;
import com.aiot.broker.grpc.NodeClient;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.SessionEventPublisher;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DeliveryResult;
import com.aiot.contract.v1.Owner;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import org.apache.pekko.actor.typed.ActorRef;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;

/** 会话层与接入层测试共用的内存替身。 */
public final class SessionTestKit {

    public static final NodeIdentity NODE = new NodeIdentity("broker-test", "boot-1");
    public static final SelfProtection NOOP_SELF_PROTECTION =
        new SelfProtection(java.time.Clock.systemUTC(), Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE, Integer.MAX_VALUE);
    public static final NodeClient NOOP_NODE_CLIENT =
        (nodeId, scope, endpointId, owner, reason) -> CompletableFuture.completedFuture(false);
    private static final AtomicLong ORDER = new AtomicLong();

    private SessionTestKit() {}

    public static SessionContext context(String clientId, long epoch) {
        return new SessionContext(new SessionKey("prod", clientId), epoch, UUID.randomUUID(),
            ORDER.incrementAndGet(), "tbox-m1", "tbox-m1-r3", "10.0.0.8:50123", 60);
    }

    /** 上行写入由测试逐条决定成功或失败。 */
    public static final class ManualIngress implements IngressPublisher {
        public final BlockingQueue<Pending> pending = new LinkedBlockingQueue<>();

        public record Pending(RawIngressEvent event, CompletableFuture<PublishReceipt> future) {
            public void succeed() {
                future.complete(new PublishReceipt(event.priority().topicName(), 0, 0L));
            }
        }

        @Override
        public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
            CompletableFuture<PublishReceipt> future = new CompletableFuture<>();
            pending.add(new Pending(event, future));
            return future;
        }

        public Pending take() throws InterruptedException {
            Pending next = pending.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no uplink reached the ingress publisher within 3s");
            }
            return next;
        }
    }

    /** 上行写入立即成功，并记录收到的事件。 */
    public static final class RecordingIngress implements IngressPublisher {
        public final BlockingQueue<RawIngressEvent> events = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
            events.add(event);
            return CompletableFuture.completedFuture(new PublishReceipt(event.priority().topicName(), 0, 0L));
        }

        public RawIngressEvent take() throws InterruptedException {
            RawIngressEvent next = events.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no uplink reached the ingress publisher within 3s");
            }
            return next;
        }
    }

    public static final class RecordingEvents implements SessionEventPublisher {
        public final BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<Void> publish(SessionEvent event) {
            events.add(event);
            return CompletableFuture.completedFuture(null);
        }

        public SessionEvent take() throws InterruptedException {
            SessionEvent next = events.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no session event within 3s");
            }
            return next;
        }
    }

    /** 进程内目录：代次单调递增，记录每次注销；gate 未完成时注册挂起，用来模拟 Redis 往返。 */
    public static final class InMemoryDirectory implements SessionDirectory {
        public final List<String> registered = new CopyOnWriteArrayList<>();
        public final List<String> unregistered = new CopyOnWriteArrayList<>();
        public final List<UUID> registeredIds = new CopyOnWriteArrayList<>();
        public final List<UUID> unregisteredIds = new CopyOnWriteArrayList<>();
        public volatile boolean available = true;
        public volatile CompletableFuture<Void> gate = CompletableFuture.completedFuture(null);
        private final AtomicLong epochs = new AtomicLong(1000L);

        @Override
        public CompletionStage<Registration> register(SessionKey key, UUID connectionId) {
            registeredIds.add(connectionId);
            registered.add(key.canonicalKey());
            if (!available) {
                return CompletableFuture.failedFuture(new IllegalStateException("directory unavailable"));
            }
            return gate.thenApply(open -> new Registration(epochs.incrementAndGet(), "", "", ""));
        }

        @Override
        public CompletionStage<java.util.Optional<SessionOwner>> lookup(SessionKey key) {
            return CompletableFuture.completedFuture(java.util.Optional.empty());
        }

        @Override
        public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId) {
            unregisteredIds.add(connectionId);
            unregistered.add(key.canonicalKey() + "@" + epoch);
            return CompletableFuture.completedFuture(true);
        }
    }

    public static final class RecordingResults implements DeliveryResultPublisher {
        public final BlockingQueue<DeliveryResult> results = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<Void> publish(DeliveryResult result) {
            results.add(result);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RecordingSink implements SessionActor.OutboundFrameSink {
        public final BlockingQueue<Integer> pubAcks = new LinkedBlockingQueue<>();
        public final BlockingQueue<DisconnectReason> closes = new LinkedBlockingQueue<>();
        public final CompletableFuture<ActorRef<SessionActor.Command>> actor = new CompletableFuture<>();
        private final AtomicBoolean open = new AtomicBoolean(true);

        @Override
        public void opened(ActorRef<SessionActor.Command> ref) {
            actor.complete(ref);
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public boolean isWritable() {
            return true;
        }

        @Override
        public boolean publishDownlink(int packetId, int qos, String topic, byte[] payload) {
            return false;
        }

        @Override
        public void complete(SessionActor.Delivery delivery, boolean success) {
            if (delivery.packetId() != null && success) pubAcks.add(delivery.packetId());
        }

        @Override
        public void closeConnection(DisconnectReason reason) {
            if (open.getAndSet(false)) closes.add(reason);
        }
    }
}
