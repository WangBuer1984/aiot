// aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java
package com.aiot.broker;

import com.aiot.broker.cluster.JwtKeyRefresher;
import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.cluster.NodeRegistry;
import com.aiot.broker.cluster.SelfProtection;
import com.aiot.broker.cluster.DrainController;
import com.aiot.broker.cluster.DirectoryReconciler;
import com.aiot.broker.downlink.DownlinkDispatcher;
import com.aiot.broker.downlink.DeliveryResultCache;
import com.aiot.broker.grpc.BrokerGrpcServer;
import com.aiot.broker.grpc.DownlinkService;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionRegistry;
import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverDownlinkResponse;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.QueryDeliveryRequest;
import com.aiot.contract.v1.QueryDeliveryResponse;
import com.aiot.contract.v1.Owner;
import com.aiot.broker.grpc.GrpcNodeClient;
import com.aiot.broker.cluster.RevocationCache;
import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.config.BrokerProperties;
import com.aiot.broker.directory.RedisSessionDirectory;
import com.aiot.broker.ingress.KafkaIngressPublisher;
import com.aiot.broker.session.SessionServices;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.transport.ConnectionServices;
import com.aiot.broker.transport.IngressBudget;
import com.aiot.broker.transport.MqttBrokerServer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.id.IdGenerator;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.apache.pekko.actor.typed.ActorSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.File;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** 停机时限时等待首发，未确认的已登记事件由其他实例或重启后的本节点接管。 */
@Component
public class BrokerRuntime implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BrokerRuntime.class);

    private final BrokerProperties properties;
    private final io.micrometer.core.instrument.MeterRegistry meterRegistry;

    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> redisConnection;
    private NodeRegistry nodeRegistry;
    private NodeIdentity node;
    private GrpcNodeClient nodeClient;
    private BrokerGrpcServer grpcServer;
    private DrainController drainController;
    private DirectoryReconciler reconciler;
    private SessionRegistry registry;
    private final java.util.concurrent.atomic.AtomicBoolean reconciling = new java.util.concurrent.atomic.AtomicBoolean();
    private SelfProtection selfProtection;
    private KafkaIngressPublisher publisher;
    private ActorSystem<SessionSupervisor.Command> actorSystem;
    private MqttBrokerServer server;
    private ScheduledExecutorService scheduler;
    private volatile int mqttPort;
    private volatile boolean running;

    public BrokerRuntime(BrokerProperties properties, io.micrometer.core.instrument.MeterRegistry meterRegistry) {
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public void start() {
        try {
            doStart();
            running = true;
        } catch (Exception e) {
            stop();
            throw new IllegalStateException("aiot-broker failed to start: " + e.getMessage(), e);
        }
    }

    private void doStart() throws Exception {
        SslContext sslContext = sslContext();
        this.node = new NodeIdentity(
            properties.nodeId().isBlank() ? InetAddress.getLocalHost().getHostName() : properties.nodeId(),
            IdGenerator.nextUuidV7().toString()
        );

        redisClient = RedisClient.create(properties.redisUri());
        redisClient.setOptions(ClientOptions.builder()
            // Redis 断开时命令立即失败而不是排队，建连路径才能及时返回「服务不可用」
            .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
            .timeoutOptions(TimeoutOptions.enabled(properties.redisTimeout()))
            .build());
        redisConnection = redisClient.connect();
        RedisAsyncCommands<String, String> redis = redisConnection.async();

        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        JwtKeyRefresher keyRefresher = new JwtKeyRefresher(redis, verifier);
        RevocationCache revocations = new RevocationCache(redis, Clock.systemUTC());
        String advertised = properties.advertisedGrpcAddress().isEmpty()
            ? defaultAdvertisedAddress() + ":" + properties.grpcPort()
            : properties.advertisedGrpcAddress();
        nodeRegistry = new NodeRegistry(redis, node, properties.heartbeatTtl(), advertised);
        nodeClient = new GrpcNodeClient(nodeId -> {
            String address;
            try {
                address = nodeRegistry.addressOf(nodeId).toCompletableFuture().join();
            } catch (RuntimeException e) {
                return null;
            }
            if (address == null || address.isBlank()) return null;
            return io.grpc.ManagedChannelBuilder.forTarget(address).usePlaintext().build();
        });

        // 启动时必须先拿到公钥、吊销名单并写出首个心跳，否则宁可启动失败也不带着空状态接入终端
        if (await(keyRefresher.refresh()) == 0) {
            throw new IllegalStateException("no usable JWT public key in Redis hash aiot:jwt:keys");
        }
        await(revocations.refresh());
        await(nodeRegistry.beat());

        RedisSessionDirectory directory = new RedisSessionDirectory(redis, node);
        publisher = new KafkaIngressPublisher(properties.kafkaBootstrapServers(), properties.kafkaMaxInFlight());
        registry = new SessionRegistry();
        actorSystem = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(
                publisher, publisher, publisher, directory, node, properties.maxInFlightPerSession(), registry
            )),
            "aiot-broker"
        );

        BrokerNettyConfig nettyConfig = BrokerNettyConfig.defaults(properties.mqttHost(), properties.mqttPort())
            .withLimits(properties.maxMqttFrameBytes(), properties.minKeepAliveSeconds(), properties.maxKeepAliveSeconds());
        selfProtection = new SelfProtection(
            Clock.systemUTC(),
            properties.maxConnections(),
            properties.maxConnectRatePerSecond(),
            properties.maxOffHeapBytes(),
            properties.kafkaMaxInFlight()
        );
        server = new MqttBrokerServer(
            new ConnectionServices(nettyConfig, verifier, revocations, directory, actorSystem, Clock.systemUTC(),
                IngressBudget.defaults(properties.maxInFlightPerSession(), properties.qos0Rate(), properties.qos0Burst()),
                node, nodeClient, selfProtection),
            sslContext
        );
        mqttPort = server.start();

        DownlinkDispatcher dispatcher = new DownlinkDispatcher(node, new DownlinkDispatcher.SessionSink() {
            @Override
            public java.util.Optional<SessionContext> find(com.aiot.common.model.SessionKey key) {
                return registry.find(key).map(SessionRegistry.Entry::session);
            }

            @Override
            public boolean deliver(SessionContext session, DeliverDownlinkRequest request) {
                SessionRegistry.Entry entry = registry.find(session.sessionKey()).orElse(null);
                if (entry == null) return false;
                long remainingMs = Math.max(0L, request.getDeadlineEpochMs() - System.currentTimeMillis());
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(remainingMs);
                entry.ref().tell(new SessionActor.DeliverDownlink(
                    request.getDeliveryId(), request.getMessageId(), request.getQos(),
                    request.getTopic(), request.getPayload().toByteArray(), deadline));
                return true;
            }
        }, new DeliveryResultCache(), meterRegistry);
        DownlinkService downlinkService = new DownlinkService() {
            @Override public DeliverDownlinkResponse deliver(DeliverDownlinkRequest request) {
                if (reconciling.get()) {
                    return DeliverDownlinkResponse.newBuilder()
                        .setStatus(com.aiot.contract.v1.DeliverStatus.NOT_SENT)
                        .setReason("reconciling").build();
                }
                return dispatcher.deliver(request);
            }
            @Override public QueryDeliveryResponse query(QueryDeliveryRequest request) {
                return dispatcher.query(request.getDeliveryId());
            }
            @Override public ForceDisconnectResponse forceDisconnect(ForceDisconnectRequest request) {
                SessionRegistry.Entry entry = registry.find(
                    new com.aiot.common.model.SessionKey(request.getScope(), request.getEndpointId())).orElse(null);
                boolean disconnected = entry != null && ownerMatches(request.getOwner(), entry.session());
                if (disconnected) {
                    com.aiot.contract.v1.DisconnectReason reason = "SUPERSEDED".equals(request.getReason())
                        ? com.aiot.contract.v1.DisconnectReason.SUPERSEDED
                        : com.aiot.contract.v1.DisconnectReason.FORCED;
                    entry.ref().tell(new SessionActor.DisconnectRequested(entry.session(), reason));
                }
                return ForceDisconnectResponse.newBuilder().setDisconnected(disconnected).build();
            }
        };
        meterRegistry.gauge("aiot.broker.connections", selfProtection, SelfProtection::connections);
        meterRegistry.gauge("aiot.broker.kafka.inflight", selfProtection, SelfProtection::kafkaInFlight);
        grpcServer = new BrokerGrpcServer(downlinkService, properties.grpcPort());
        grpcServer.start();
        drainController = new DrainController(Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("broker-drain").daemon(true).factory()));

        scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("broker-sync").daemon(true).factory()
        );
        reconciler = new DirectoryReconciler(directory, (session, outcome) -> {
            if (outcome == DirectoryReconciler.Outcome.MATCH) return;
            com.aiot.contract.v1.DisconnectReason reason = outcome == DirectoryReconciler.Outcome.MISSING
                ? com.aiot.contract.v1.DisconnectReason.CONNECTION_LOST
                : com.aiot.contract.v1.DisconnectReason.SUPERSEDED;
            registry.find(session.sessionKey()).ifPresent(entry ->
                entry.ref().tell(new SessionActor.DisconnectRequested(session, reason)));
        });
        schedule("node heartbeat", properties.heartbeatInterval().toMillis(), () -> nodeRegistry.beat().thenAccept(continuous -> {
            if (!continuous) {
                log.warn("Node heartbeat was missing in Redis; reconciling local sessions against the directory");
                reconciling.set(true);
                reconciler.reconcile(registry.contexts()).whenComplete((ignored, error) -> {
                    reconciling.set(false);
                    if (error != null) {
                        log.warn("Directory reconciliation failed: {}", error.toString());
                    }
                });
            }
        }));
        schedule("JWT key sync", properties.syncInterval().toMillis(), keyRefresher::refresh);
        schedule("revocation sync", properties.syncInterval().toMillis(), revocations::refresh);
        schedule("self-protection", properties.syncInterval().toMillis(), () -> {
            selfProtection.recordKafkaInFlight(publisher == null ? 0 : publisher.inFlight());
            selfProtection.recordOffHeapBytes(io.netty.util.internal.PlatformDependent.usedDirectMemory());
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        });
        schedule("directory cleanup", properties.reconcileInterval().toMillis(), () -> {
            directory.reconcile(properties.reconcileBatchSize());
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        });

        log.info("aiot-broker started nodeId={} bootId={} mqttPort={} tls={}",
            node.nodeId(), node.bootId(), mqttPort, properties.tlsEnabled());
    }

    private String defaultAdvertisedAddress() {
        String bindHost = properties.mqttHost();
        if (bindHost == null || bindHost.isBlank() || "0.0.0.0".equals(bindHost) || "::".equals(bindHost)) {
            try {
                return java.net.InetAddress.getLocalHost().getHostName();
            } catch (java.net.UnknownHostException e) {
                log.warn("Could not resolve a routable advertised gRPC address; using localhost");
                return "localhost";
            }
        }
        return bindHost;
    }

    private boolean ownerMatches(Owner owner, SessionContext session) {
        return owner != null
            && node.nodeId().equals(owner.getNodeId())
            && node.bootId().equals(owner.getBootId())
            && owner.getEpoch() == session.epoch()
            && java.util.Arrays.equals(owner.getConnectionId().toByteArray(),
                com.aiot.common.id.IdGenerator.toBytes(session.connectionId()));
    }

    private SslContext sslContext() throws Exception {
        if (!properties.tlsEnabled()) {
            log.warn("MQTT listener runs WITHOUT TLS; only acceptable in tests or behind a trusted TLS terminator");
            return null;
        }
        if (properties.tlsCertificate().isBlank() || properties.tlsPrivateKey().isBlank()) {
            throw new IllegalStateException("aiot.broker.tls-certificate and tls-private-key are required when TLS is enabled");
        }
        return SslContextBuilder.forServer(new File(properties.tlsCertificate()), new File(properties.tlsPrivateKey())).build();
    }

    private void schedule(String name, long periodMs, Supplier<CompletionStage<?>> task) {
        var active = new java.util.concurrent.atomic.AtomicBoolean();
        scheduler.scheduleWithFixedDelay(() -> {
            if (!active.compareAndSet(false, true)) return;
            try {
                task.get().whenComplete((ignored, error) -> {
                    active.set(false);
                    if (error != null) log.warn("{} failed: {}", name, error.toString());
                });
            } catch (RuntimeException e) {
                active.set(false);
                log.warn("{} failed: {}", name, e.toString());
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    private <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(properties.redisTimeout().toMillis() + 1_000, TimeUnit.MILLISECONDS);
    }

    public SelfProtection selfProtection() {
        return selfProtection;
    }

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (server != null) {
            server.stopAccepting();
        }
        if (registry != null && drainController != null) {
            java.util.List<Runnable> disconnects = new java.util.ArrayList<>();
            registry.forEach(entry -> disconnects.add(() -> entry.ref().tell(
                new SessionActor.DisconnectRequested(entry.session(),
                    com.aiot.contract.v1.DisconnectReason.BROKER_SHUTDOWN))));
            long drainSeconds = Math.min(60L, Math.max(10L,
                (long) Math.ceil(disconnects.size() / (double) Math.max(1, properties.drainRatePerSecond())) + 5L));
            int remaining = drainController.drain(
                disconnects, properties.drainRatePerSecond(), Duration.ofSeconds(drainSeconds));
            if (remaining > 0) {
                log.warn("Drain deadline reached with {} sessions not yet disconnected", remaining);
            }
        }
        if (drainController != null) {
            // 控制器内部线程只服务本次排空
        }
        if (actorSystem != null) {
            // 先停会话：每个 SessionActor 在停止时写出下线事件并清除目录归属
            actorSystem.terminate();
            try {
                actorSystem.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Actor system did not terminate cleanly: {}", e.toString());
            }
        }
        if (grpcServer != null) {
            grpcServer.close();
        }
        if (server != null) {
            server.close();
        }
        if (publisher != null) {
            try {
                // PostStop 的上线/下线事件是异步提交的；先等它们写完，再清空队列并关闭生产者
                publisher.drain(Duration.ofSeconds(5));
                publisher.close();
            } catch (RuntimeException e) {
                log.warn("Kafka shutdown incomplete: {}", e.toString());
            }
        }
        if (nodeRegistry != null) {
            try {
                nodeRegistry.resign().toCompletableFuture().get(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Could not remove node heartbeat: {}", e.toString());
            }
        }
        if (nodeClient != null) {
            nodeClient.close();
        }
        if (redisConnection != null) {
            redisConnection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 实际监听端口；配置为 0 时由系统分配。 */
    public int mqttPort() {
        return mqttPort;
    }
}
