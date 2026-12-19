// aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java
package com.aiot.broker;

import com.aiot.broker.cluster.JwtKeyRefresher;
import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.cluster.NodeRegistry;
import com.aiot.broker.cluster.SelfProtection;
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

    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> redisConnection;
    private NodeRegistry nodeRegistry;
    private GrpcNodeClient nodeClient;
    private KafkaIngressPublisher publisher;
    private ActorSystem<SessionSupervisor.Command> actorSystem;
    private MqttBrokerServer server;
    private ScheduledExecutorService scheduler;
    private volatile int mqttPort;
    private volatile boolean running;

    public BrokerRuntime(BrokerProperties properties) {
        this.properties = properties;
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
        NodeIdentity node = new NodeIdentity(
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
            ? properties.mqttHost() + ":" + properties.grpcPort()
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
        actorSystem = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(
                publisher, publisher, publisher, directory, node, properties.maxInFlightPerSession()
            )),
            "aiot-broker"
        );

        BrokerNettyConfig nettyConfig = BrokerNettyConfig.defaults(properties.mqttHost(), properties.mqttPort())
            .withLimits(properties.maxMqttFrameBytes(), properties.minKeepAliveSeconds(), properties.maxKeepAliveSeconds());
        SelfProtection selfProtection = new SelfProtection(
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

        scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("broker-sync").daemon(true).factory()
        );
        schedule("node heartbeat", properties.heartbeatInterval().toMillis(), () -> nodeRegistry.beat().thenAccept(continuous -> {
            if (!continuous) {
                log.warn("Node heartbeat was missing in Redis; directory entries of this node may have been treated as offline");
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

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (server != null) {
            server.stopAccepting();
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
