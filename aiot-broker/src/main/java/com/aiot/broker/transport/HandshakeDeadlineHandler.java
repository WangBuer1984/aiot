// aiot-broker/src/main/java/com/aiot/broker/transport/HandshakeDeadlineHandler.java
package com.aiot.broker.transport;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.mqtt.MqttConnectMessage;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 绝对握手截止时间：从连接建立开始计时，不因收到字节而重置。
 * 收到完整 CONNECT 后取消；超时直接关闭连接。
 */
public final class HandshakeDeadlineHandler extends ChannelInboundHandlerAdapter {

    private final int timeoutSeconds;
    private ScheduledFuture<?> deadline;

    public HandshakeDeadlineHandler(int timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        deadline = ctx.executor().schedule(() -> {
            if (ctx.channel().isActive()) {
                ctx.close();
            }
        }, timeoutSeconds, TimeUnit.SECONDS);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof MqttConnectMessage) {
            cancel();
        }
        ctx.fireChannelRead(msg);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        cancel();
    }

    private void cancel() {
        ScheduledFuture<?> current = deadline;
        if (current != null) {
            current.cancel(false);
            deadline = null;
        }
    }
}
