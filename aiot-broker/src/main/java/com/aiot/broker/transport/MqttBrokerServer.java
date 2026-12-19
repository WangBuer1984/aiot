// aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.IdleStateHandler;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public final class MqttBrokerServer implements AutoCloseable {

    private final ConnectionServices services;
    private final SslContext sslContext;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    /** sslContext 为 null 时监听明文端口，只用于测试或 TLS 已在可信边界终止的环境。 */
    public MqttBrokerServer(ConnectionServices services, SslContext sslContext) {
        this.services = services;
        this.sslContext = sslContext;
    }

    public int start() throws InterruptedException {
        BrokerNettyConfig config = services.config();
        boolean useEpoll = Epoll.isAvailable();
        var ioFactory = useEpoll ? EpollIoHandler.newFactory() : NioIoHandler.newFactory();
        this.bossGroup = new MultiThreadIoEventLoopGroup(config.bossThreads(), ioFactory);
        this.workerGroup = new MultiThreadIoEventLoopGroup(config.workerThreads(), ioFactory);

        ServerBootstrap bootstrap = new ServerBootstrap()
            .group(bossGroup, workerGroup)
            .channel(useEpoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
            .option(ChannelOption.SO_BACKLOG, config.soBacklog())
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.SO_RCVBUF, config.soRcvBufBytes())
            .childOption(ChannelOption.SO_SNDBUF, config.soSndBufBytes())
            .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
            .childOption(
                ChannelOption.RCVBUF_ALLOCATOR,
                new AdaptiveRecvByteBufAllocator(
                    config.minRecvBufBytes(),
                    config.initialRecvBufBytes(),
                    config.maxRecvBufBytes()
                )
            )
            .childOption(
                ChannelOption.WRITE_BUFFER_WATER_MARK,
                new WriteBufferWaterMark(config.writeBufferLowWaterMark(), config.writeBufferHighWaterMark())
            )
            .childHandler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    if (sslContext != null) {
                        SslHandler ssl = sslContext.newHandler(ch.alloc());
                        ssl.setHandshakeTimeout(config.handshakeTimeoutSeconds(), TimeUnit.SECONDS);
                        ch.pipeline().addLast("ssl", ssl);
                    }
                    // CONNECT 完成前用握手超时兜底，建连后替换为 1.5 倍 Keep Alive
                    ch.pipeline().addLast(
                        "idleHandler",
                        new IdleStateHandler(config.handshakeTimeoutSeconds(), 0, 0, TimeUnit.SECONDS)
                    );
                    ch.pipeline().addLast("mqttDecoder", new MqttDecoder(config.maxMqttFrameBytes()));
                    ch.pipeline().addLast("mqttEncoder", MqttEncoder.INSTANCE);
                    ch.pipeline().addLast("connectDeadline", new HandshakeDeadlineHandler(config.handshakeTimeoutSeconds()));
                    ch.pipeline().addLast("mqttHandler", new MqttConnectionHandler(services));
                }
            });

        this.serverChannel = bootstrap.bind(config.host(), config.port()).sync().channel();
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    /** 停止接受新连接，存量连接保持不动。 */
    public void stopAccepting() {
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
    }

    @Override
    public void close() {
        stopAccepting();
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }
}
