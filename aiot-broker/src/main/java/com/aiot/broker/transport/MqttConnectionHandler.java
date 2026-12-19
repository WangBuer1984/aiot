// aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java
package com.aiot.broker.transport;

import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.contract.v1.Owner;
import com.google.protobuf.ByteString;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.InvalidTokenException;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DisconnectReason;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import org.apache.pekko.actor.typed.ActorRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Inet6Address;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;

/**
 * 一条 MQTT 连接的入站处理。全部逻辑运行在该连接的 EventLoop 上，不做任何阻塞调用：
 * JWT 在内存中验签，会话目录注册是异步的，注册完成前暂停读取。
 */
public final class MqttConnectionHandler extends SimpleChannelInboundHandler<MqttMessage> {

    private static final Logger log = LoggerFactory.getLogger(MqttConnectionHandler.class);

    private enum State { AWAITING_CONNECT, REGISTERING, CONNECTED, REJECTED }

    private static final int MAX_PACKETS_BEHIND_CONNECT = 16;
    private static final AtomicLong REGISTRATION_ORDERS = new AtomicLong();

    private final ConnectionServices services;
    private final IngressTopicClassifier classifier = new IngressTopicClassifier();
    // MQTT 3.1.1 允许终端不等 CONNACK 就紧跟 CONNECT 发送报文，目录注册完成前先暂存
    private final ArrayDeque<MqttMessage> packetsBehindConnect = new ArrayDeque<>();

    private State state = State.AWAITING_CONNECT;
    private SessionKey sessionKey;
    private SessionContext session;
    private TopicAcl acl;
    private UUID connectionId;
    private long registrationOrder;
    private boolean countedConnection;
    private long queuedBytesBehindConnect;
    private DisconnectReason closeReason = DisconnectReason.CONNECTION_LOST;
    private ChannelFlow flow;
    private final ChannelSink sink = new ChannelSink();

    public MqttConnectionHandler(ConnectionServices services) {
        super(true); // autoRelease=true 确保入站 MqttPublishMessage 的 ByteBuf 成对释放
        this.services = services;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        if (msg.decoderResult().isFailure()) {
            closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
            return;
        }
        switch (state) {
            case AWAITING_CONNECT -> {
                if (msg.fixedHeader().messageType() == MqttMessageType.CONNECT) {
                    handleConnect(ctx, (MqttConnectMessage) msg);
                } else {
                    ctx.close();
                }
            }
            case REGISTERING -> {
                int payloadBytes = payloadBytes(msg);
                if (packetsBehindConnect.size() >= MAX_PACKETS_BEHIND_CONNECT
                    || queuedBytesBehindConnect + payloadBytes > 2L * services.config().maxMqttFrameBytes()) {
                    closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
                } else {
                    packetsBehindConnect.add(ReferenceCountUtil.retain(msg));
                    queuedBytesBehindConnect += payloadBytes;
                }
            }
            case CONNECTED -> dispatch(ctx, msg);
            case REJECTED -> {
                // 已回拒绝码并在关闭途中，同一批读到的后续报文一律丢弃，不给第二次尝试的机会
            }
        }
    }

    private void dispatch(ChannelHandlerContext ctx, MqttMessage msg) {
        switch (msg.fixedHeader().messageType()) {
            case PUBLISH -> handlePublish(ctx, (MqttPublishMessage) msg);
            case SUBSCRIBE -> handleSubscribe(ctx, (MqttSubscribeMessage) msg);
            case UNSUBSCRIBE -> writeIfWritable(ctx,
                MqttMessageBuilders.unsubAck()
                    .packetId(((MqttUnsubscribeMessage) msg).variableHeader().messageId())
                    .build()
            );
            case PUBACK -> handlePubAck(ctx, (MqttPubAckMessage) msg);
            case PINGREQ -> writeIfWritable(ctx, new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0)
            ));
            case DISCONNECT -> closeWith(ctx, DisconnectReason.NORMAL_DISCONNECT);
            // 第二个 CONNECT、QoS 2 流程等首版未实现的报文一律断开，不静默降级
            default -> closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
        }
    }

    /** 终端对下行 QoS 1 的确认；迟到与否由会话按在途截止时间判断。 */
    private void handlePubAck(ChannelHandlerContext ctx, MqttPubAckMessage msg) {
        ActorRef<SessionActor.Command> actor = sink.actorOrNull();
        if (actor != null && session != null) {
            actor.tell(new SessionActor.DownlinkPubAck(msg.variableHeader().messageId()));
        }
    }

    /** 出站控制响应不排队：通道不可写时直接丢弃，避免无界出站积压。 */
    private void writeIfWritable(ChannelHandlerContext ctx, MqttMessage message) {
        if (ctx.channel().isWritable()) {
            ctx.writeAndFlush(message);
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        if (flow != null) {
            flow.refreshReads();
        }
        ctx.fireChannelWritabilityChanged();
    }

    private void handleConnect(ChannelHandlerContext ctx, MqttConnectMessage msg) {
        if (!services.selfProtection().tryConnect()) {
            log.warn("CONNECT rejected by self-protection: connections={}, connectsInWindow={}",
                services.selfProtection().connections(), services.selfProtection().connectsInWindow());
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            return;
        }
        countedConnection = true;
        int protocolLevel = msg.variableHeader().version();
        if (protocolLevel != MqttVersion.MQTT_3_1_1.protocolLevel()) {
            reject(ctx, protocolLevel == MqttVersion.MQTT_5.protocolLevel()
                ? MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION
                : MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }
        // 首版只接受 Clean Session=1，并拒绝遗嘱；持久会话与遗嘱语义不在接入子集内。
        // MQTT 3.1.1 没有"特性不支持"返回码，借用 0x02 标识符被拒来区分于协议版本错误。
        if (!msg.variableHeader().isCleanSession() || msg.variableHeader().isWillFlag()) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
            return;
        }
        String clientId = msg.payload().clientIdentifier();
        int keepAlive = msg.variableHeader().keepAliveTimeSeconds();
        if (clientId == null || clientId.isBlank()
            || keepAlive < services.config().minKeepAliveSeconds()
            || keepAlive > services.config().maxKeepAliveSeconds()) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
            return;
        }
        byte[] password = msg.payload().passwordInBytes();
        if (password == null || password.length == 0) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
            return;
        }
        DeviceClaims claims;
        try {
            claims = services.verifier().verify(new String(password, StandardCharsets.UTF_8), services.clock().instant());
        } catch (InvalidTokenException invalid) {
            log.debug("CONNECT rejected for clientId={}: {}", clientId, invalid.reason());
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
            return;
        }
        // Client ID 必须等于 JWT 的 endpointId，一台终端同一时刻只有一个会话键
        if (!clientId.equals(claims.endpointId()) || services.revocations().isRevoked(claims.endpointId(), claims.jti())) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED);
            return;
        }

        this.state = State.REGISTERING;
        this.sessionKey = new SessionKey(claims.scope(), clientId);
        this.acl = new TopicAcl(claims);
        this.connectionId = IdGenerator.nextUuidV7();
        // 在跨到 Redis 之前取号：注册序号必须反映发起顺序，不能反映各 EventLoop 的回调到达顺序
        this.registrationOrder = REGISTRATION_ORDERS.incrementAndGet();
        // 目录返回前不读取后续报文，避免终端紧跟 CONNECT 发出的 PUBLISH 在会话建立前到达
        ctx.channel().config().setAutoRead(false);
        try {
            services.directory().register(sessionKey, connectionId).whenComplete((registration, error) ->
                ctx.executor().execute(() -> onRegistered(ctx, claims, keepAlive, registration, error)));
        } catch (RuntimeException e) {
            onRegistered(ctx, claims, keepAlive, null, e);
        }
    }

    private void onRegistered(
        ChannelHandlerContext ctx, DeviceClaims claims, int keepAlive, Registration registration, Throwable error
    ) {
        Channel ch = ctx.channel();
        if (error != null) {
            // Redis 不可用：不接受新连接，让终端退避后重试；存量连接不受影响
            log.warn("Session directory unavailable, refusing CONNECT of {}: {}", sessionKey.canonicalKey(), error.toString());
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            return;
        }
        if (!ch.isActive()) {
            services.directory().unregister(sessionKey, registration.epoch(), connectionId);
            return;
        }
        this.session = new SessionContext(
            sessionKey,
            registration.epoch(),
            connectionId,
            registrationOrder,
            claims.productId(),
            claims.productRevision(),
            formatRemoteAddress(ch.remoteAddress()),
            keepAlive,
            registration.hadPreviousOwner()
        );
        this.state = State.CONNECTED;
        this.flow = new ChannelFlow(ctx, services.budget(), () -> closeWith(ctx, DisconnectReason.PERSIST_FAILED));
        long readerIdleSeconds = Math.round(keepAlive * 1.5);
        ctx.pipeline().replace("idleHandler", "idleHandler", new IdleStateHandler(readerIdleSeconds, 0, 0, TimeUnit.SECONDS));

        // 新连接从其他节点接管了归属：异步通知旧节点断开旧连接，不阻塞建连
        String previousNode = registration.previousNodeId();
        if (previousNode != null && !previousNode.isEmpty() && !previousNode.equals(services.node().nodeId())) {
            Owner previousOwner = Owner.newBuilder()
                .setNodeId(previousNode)
                .setBootId(registration.previousBootId())
                .setConnectionId(ByteString.copyFrom(
                    IdGenerator.toBytes(parseUuid(registration.previousConnectionId()))))
                .setEpoch(registration.previousEpoch())
                .build();
            java.util.concurrent.CompletableFuture.runAsync(() ->
                services.nodeClient().forceDisconnect(previousNode, sessionKey.scope(), sessionKey.clientId(),
                        previousOwner, "SUPERSEDED")
                    .whenComplete((disconnected, failure) -> {
                        if (failure != null) {
                            log.warn("Cross-node ForceDisconnect to {} failed: {}", previousNode, failure.toString());
                        }
                    }));
        }

        // CONNACK 与 CONNECT 后暂存报文的派发推迟到 SessionActor.opened()，避免 Actor 未就绪时丢失首批 PUBLISH
        services.supervisor().tell(new SessionSupervisor.OpenSession(session, sink.bind(ctx)));
    }

    private static java.util.UUID parseUuid(String value) {
        try {
            return java.util.UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            return new java.util.UUID(0L, 0L);
        }
    }

    private void onSessionOpened(ChannelHandlerContext ctx) {
        if (state != State.CONNECTED || !ctx.channel().isActive()) {
            // 连接在 Actor 启动前或启动瞬间已关闭：显式停止会话，补出 OFFLINE 并注销目录。
            // 此时 state 可能已是 REJECTED，不能再直接返回。
            ActorRef<SessionActor.Command> opened = sink.actorOrNull();
            if (opened != null && session != null) {
                opened.tell(new SessionActor.DisconnectRequested(session, closeReason));
            }
            return;
        }
        ctx.writeAndFlush(connAck(MqttConnectReturnCode.CONNECTION_ACCEPTED));
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            try {
                if (ctx.channel().isActive()) {
                    dispatch(ctx, queued);
                }
            } finally {
                ReferenceCountUtil.release(queued);
            }
        }
        queuedBytesBehindConnect = 0;
        flow.refreshReads();
    }

    private void handlePublish(ChannelHandlerContext ctx, MqttPublishMessage msg) {
        String topic = msg.variableHeader().topicName();
        MqttQoS qos = msg.fixedHeader().qosLevel();
        if (qos == MqttQoS.EXACTLY_ONCE || msg.fixedHeader().isRetain()) {
            closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
            return;
        }
        if (!acl.canPublish(topic)) {
            // MQTT 3.1.1 没有发布拒绝报文，越权发布只能断开
            closeWith(ctx, DisconnectReason.NOT_AUTHORIZED);
            return;
        }
        // 校时快路径：Broker 本地直回，不经过 Kafka 与 SessionActor；仍受 QoS 0 速率与可写状态约束
        if (qos == MqttQoS.AT_MOST_ONCE && MqttTimeSyncHandler.isTimeSyncTopic(topic)) {
            if (flow == null || !ctx.channel().isWritable() || !flow.tryAcquireQos0()) {
                return;
            }
            MqttTimeSyncHandler.replyFastPath(ctx, topic, msg.payload());
            return;
        }
        if (session == null || !sink.isOpen()) {
            return;
        }
        IngressPriority priority = classifier.classify(topic);
        Integer packetId = (qos == MqttQoS.AT_LEAST_ONCE) ? msg.variableHeader().packetId() : null;
        ByteBuf buf = msg.payload();
        int bytes = buf.readableBytes();
        long receivedNanos = System.nanoTime();
        SessionActor.Delivery delivery = flow.admit(priority, bytes, packetId, receivedNanos);
        if (delivery == null) {
            return;
        }
        // 跨入 Actor 邮箱前复制为独占字节数组，入站 ByteBuf 由 autoRelease 释放
        byte[] copy = new byte[bytes];
        buf.getBytes(buf.readerIndex(), copy);
        Instant receivedAt = services.clock().instant();
        sink.actor().tell(new SessionActor.InboundPublish(
            session, delivery, priority, topic, msg.fixedHeader().isDup(), receivedAt, copy
        ));
    }

    /** 下行主题按产品模板隐式订阅，SUBSCRIBE 只校验范围并应答，不改变路由。 */
    private void handleSubscribe(ChannelHandlerContext ctx, MqttSubscribeMessage msg) {
        MqttMessageBuilders.SubAckBuilder subAck = MqttMessageBuilders.subAck().packetId(msg.variableHeader().messageId());
        for (MqttTopicSubscription subscription : msg.payload().topicSubscriptions()) {
            if (!acl.canSubscribe(subscription.topicFilter())) {
                subAck.addGrantedQos(MqttQoS.FAILURE);
            } else if (subscription.qualityOfService() == MqttQoS.AT_MOST_ONCE) {
                subAck.addGrantedQos(MqttQoS.AT_MOST_ONCE);
            } else {
                // MQTT 3.1.1 允许把 QoS 2 订阅降到 QoS 1；首版不支持 QoS 2 发布
                subAck.addGrantedQos(MqttQoS.AT_LEAST_ONCE);
            }
        }
        writeIfWritable(ctx, subAck.build());
    }

    private void reject(ChannelHandlerContext ctx, MqttConnectReturnCode code) {
        this.state = State.REJECTED;
        releaseQueued();
        ctx.writeAndFlush(connAck(code)).addListener(f -> ctx.close());
    }

    private static MqttConnAckMessage connAck(MqttConnectReturnCode code) {
        // 会话只活在连接内，Session Present 恒为 0
        return MqttMessageBuilders.connAck().returnCode(code).sessionPresent(false).build();
    }

    private void closeWith(ChannelHandlerContext ctx, DisconnectReason reason) {
        this.closeReason = reason;
        ctx.close();
    }

    private void releaseQueued() {
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            ReferenceCountUtil.release(queued);
        }
        queuedBytesBehindConnect = 0;
    }

    private static int payloadBytes(MqttMessage msg) {
        if (msg instanceof MqttPublishMessage publish) {
            return publish.payload().readableBytes();
        }
        return 0;
    }

    /** IPv6 地址加方括号，避免与端口的冒号混淆。 */
    static String formatRemoteAddress(SocketAddress address) {
        if (address instanceof InetSocketAddress inet && inet.getAddress() != null) {
            String host = inet.getAddress().getHostAddress();
            return (inet.getAddress() instanceof Inet6Address ? "[" + host + "]" : host) + ":" + inet.getPort();
        }
        return String.valueOf(address);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent) {
            // 背压暂停读取期间不会有 channelRead，读空闲计时不代表终端失联；恢复读取后再按空闲关闭
            if (flow != null && !ctx.channel().config().isAutoRead()) {
                return;
            }
            // 握手超时或读空闲超过 1.5 倍 Keep Alive：直接关闭释放 fd，防止 CLOSE_WAIT 堆积
            closeWith(ctx, DisconnectReason.KEEPALIVE_TIMEOUT);
        } else {
            ctx.fireUserEventTriggered(evt);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (countedConnection) {
            services.selfProtection().onDisconnect();
            io.micrometer.core.instrument.Metrics
                .counter("aiot.broker.disconnects", "reason", closeReason.name()).increment();
            countedConnection = false;
        }
        releaseQueued();
        if (flow != null) {
            flow.close();
        }
        sink.markClosed();
        if (state == State.CONNECTED && session != null) {
            ActorRef<SessionActor.Command> actor = sink.actorOrNull();
            if (actor != null) {
                actor.tell(new SessionActor.DisconnectRequested(session, closeReason));
            } else {
                // Actor 尚未 opened：补偿目录，避免假在线
                services.directory().unregister(session.sessionKey(), session.epoch(), session.connectionId());
            }
        }
        state = State.REJECTED;
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("Closing MQTT channel due to exception: {}", cause.toString());
        closeWith(ctx, cause instanceof DecoderException ? DisconnectReason.PROTOCOL_ERROR : DisconnectReason.CONNECTION_LOST);
    }

    /** SessionActor 写回本连接的出口。所有写操作切回 EventLoop。 */
    private final class ChannelSink implements SessionActor.OutboundFrameSink {
        private final AtomicBoolean open = new AtomicBoolean(true);
        private volatile ChannelHandlerContext ctx;
        private volatile ActorRef<SessionActor.Command> actor;

        ChannelSink bind(ChannelHandlerContext bound) {
            this.ctx = bound;
            return this;
        }

        ActorRef<SessionActor.Command> actor() {
            ActorRef<SessionActor.Command> ref = actor;
            if (ref == null) {
                throw new IllegalStateException("session actor not opened yet");
            }
            return ref;
        }

        ActorRef<SessionActor.Command> actorOrNull() {
            return actor;
        }

        void markClosed() {
            open.set(false);
        }

        @Override
        public void opened(ActorRef<SessionActor.Command> ref) {
            this.actor = ref;
            ChannelHandlerContext bound = ctx;
            if (bound != null) {
                bound.executor().execute(() -> onSessionOpened(bound));
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public boolean isWritable() {
            ChannelHandlerContext bound = ctx;
            return bound != null && bound.channel().isActive() && bound.channel().isWritable();
        }

        @Override
        public boolean publishDownlink(int packetId, int qos, String topic, byte[] payload) {
            ChannelHandlerContext bound = ctx;
            if (bound == null || !bound.channel().isActive() || !bound.channel().isWritable()) {
                return false;
            }
            var builder = MqttMessageBuilders.publish()
                .topicName(topic)
                .qos(qos >= 1 ? MqttQoS.AT_LEAST_ONCE : MqttQoS.AT_MOST_ONCE)
                .payload(Unpooled.wrappedBuffer(payload));
            if (qos >= 1) {
                builder.messageId(packetId);
            }
            bound.writeAndFlush(builder.build());
            return true;
        }

        @Override
        public void complete(SessionActor.Delivery delivery, boolean success) {
            ChannelHandlerContext bound = ctx;
            if (bound == null) {
                return;
            }
            bound.executor().execute(() -> {
                if (!open.get() || flow == null) {
                    return;
                }
                flow.complete(delivery, success);
            });
        }

        @Override
        public void closeConnection(DisconnectReason reason) {
            ChannelHandlerContext bound = ctx;
            if (bound == null) {
                return;
            }
            bound.executor().execute(() -> {
                Channel ch = bound.channel();
                if (open.get() && ch.isActive()) {
                    closeReason = reason;
                    ch.close();
                }
            });
        }
    }
}
