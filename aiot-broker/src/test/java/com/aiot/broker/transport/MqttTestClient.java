// aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java
package com.aiot.broker.transport;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.ssl.SslContext;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** 测试用的最小 MQTT 客户端：直接收发 Netty 的 MQTT 报文对象，不做任何自动应答。 */
public final class MqttTestClient implements AutoCloseable {

    /** 收到的 PUBLISH 在 EventLoop 内复制成字节数组，避免把池化 ByteBuf 带出线程。 */
    public record ReceivedPublish(String topic, byte[] payload) {}

    private final MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    private final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
    private final Channel channel;

    public MqttTestClient(int port) throws InterruptedException {
        this(port, null);
    }

    public MqttTestClient(int port, SslContext sslContext) throws InterruptedException {
        this.channel = new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    if (sslContext != null) {
                        ch.pipeline().addLast(sslContext.newHandler(ch.alloc(), "127.0.0.1", port));
                    }
                    ch.pipeline().addLast(new MqttDecoder(1024 * 1024), MqttEncoder.INSTANCE,
                        new SimpleChannelInboundHandler<MqttMessage>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
                                if (msg instanceof MqttPublishMessage publish) {
                                    received.add(new ReceivedPublish(
                                        publish.variableHeader().topicName(), ByteBufUtil.getBytes(publish.payload())
                                    ));
                                } else {
                                    received.add(msg);
                                }
                            }
                        });
                }
            })
            .connect("127.0.0.1", port).sync().channel();
    }

    public static MqttConnectMessage connect(String clientId, String jwt, int keepAliveSeconds) {
        return connect(MqttVersion.MQTT_3_1_1, clientId, jwt, keepAliveSeconds);
    }

    public static MqttConnectMessage connect(MqttVersion version, String clientId, String jwt, int keepAliveSeconds) {
        MqttMessageBuilders.ConnectBuilder builder = MqttMessageBuilders.connect()
            .protocolVersion(version)
            .clientId(clientId)
            .keepAlive(keepAliveSeconds)
            .cleanSession(true);
        if (jwt != null) {
            builder.username(clientId).password(jwt.getBytes(StandardCharsets.UTF_8));
        }
        return builder.build();
    }

    public static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId, byte[] payload) {
        return MqttMessageBuilders.publish()
            .topicName(topic)
            .qos(qos)
            .messageId(packetId)
            .payload(Unpooled.wrappedBuffer(payload))
            .build();
    }

    /** 多个报文一次冲刷，落在同一 TCP 段里，用来模拟终端不等 CONNACK 的连发。 */
    public void send(MqttMessage... messages) throws InterruptedException {
        for (MqttMessage message : messages) {
            channel.write(message);
        }
        channel.flush();
    }
    /** 直接写原始字节，用于发送不完整的 CONNECT 等协议场景。 */
    public void sendRaw(byte[] bytes) {
        channel.writeAndFlush(Unpooled.wrappedBuffer(bytes));
    }

    public <T> T expect(Class<T> type) throws InterruptedException {
        Object next = received.poll(5, TimeUnit.SECONDS);
        if (next == null) {
            throw new AssertionError("expected " + type.getSimpleName() + " but nothing arrived within 5s");
        }
        return type.cast(next);
    }

    public Object poll(long millis) throws InterruptedException {
        return received.poll(millis, TimeUnit.MILLISECONDS);
    }

    public boolean awaitClosedByServer() throws InterruptedException {
        return awaitClosedByServer(5, TimeUnit.SECONDS);
    }

    public boolean awaitClosedByServer(long timeout, TimeUnit unit) throws InterruptedException {
        return channel.closeFuture().await(timeout, unit);
    }

    @Override
    public void close() throws InterruptedException {
        channel.close().sync();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
    }
}
