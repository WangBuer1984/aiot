// aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java
package com.aiot.broker.transport;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;

public final class MqttTimeSyncHandler {

    private MqttTimeSyncHandler() {}

    public static boolean isTimeSyncTopic(String topic) {
        return topic != null && topic.endsWith("/up/time");
    }

    public static void replyFastPath(ChannelHandlerContext ctx, String requestTopic, ByteBuf payload) {
        long t2 = System.currentTimeMillis();
        if (payload.readableBytes() < 8) {
            return;
        }
        long t1 = payload.getLong(payload.readerIndex());
        String responseTopic = requestTopic.substring(0, requestTopic.length() - "/up/time".length()) + "/down/time";

        ByteBuf out = ctx.alloc().buffer(24);
        out.writeLong(t1);
        out.writeLong(t2);
        out.writeLong(System.currentTimeMillis());

        MqttPublishMessage reply = MqttMessageBuilders.publish()
            .topicName(responseTopic)
            .qos(MqttQoS.AT_MOST_ONCE)
            .payload(out)
            .build();
        ctx.writeAndFlush(reply);
    }
}
