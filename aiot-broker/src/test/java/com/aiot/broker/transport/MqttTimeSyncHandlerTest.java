// aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java
package com.aiot.broker.transport;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttTimeSyncHandlerTest {

    private static final String REQUEST_TOPIC = "aiot/v1/prod/tbox-017/up/time";

    @Test
    void recognisesOnlyTheTimeTopic() {
        assertTrue(MqttTimeSyncHandler.isTimeSyncTopic(REQUEST_TOPIC));
        assertFalse(MqttTimeSyncHandler.isTimeSyncTopic("aiot/v1/prod/tbox-017/up/telemetry"));
        assertFalse(MqttTimeSyncHandler.isTimeSyncTopic(null));
    }

    @Test
    void repliesOnTheDownTopicEchoingT1AndAddingTwoServerTimestamps() {
        EmbeddedChannel channel = channel();
        long before = System.currentTimeMillis();

        channel.writeInbound(Unpooled.buffer(8).writeLong(1_700_000_000_123L));

        MqttPublishMessage reply = channel.readOutbound();
        try {
            assertEquals("aiot/v1/prod/tbox-017/down/time", reply.variableHeader().topicName());
            assertEquals(MqttQoS.AT_MOST_ONCE, reply.fixedHeader().qosLevel());
            ByteBuf payload = reply.payload();
            assertEquals(24, payload.readableBytes());
            assertEquals(1_700_000_000_123L, payload.readLong());
            long t2 = payload.readLong();
            long t3 = payload.readLong();
            assertTrue(t2 >= before && t3 >= t2);
        } finally {
            reply.release();
        }
        assertFalse(channel.finish());
    }

    @Test
    void staysSilentWhenTheRequestCarriesNoTimestamp() {
        EmbeddedChannel channel = channel();

        channel.writeInbound(Unpooled.buffer(4).writeInt(7));

        assertNull(channel.readOutbound());
        assertFalse(channel.finish());
    }

    private static EmbeddedChannel channel() {
        return new EmbeddedChannel(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                ByteBuf payload = (ByteBuf) msg;
                try {
                    MqttTimeSyncHandler.replyFastPath(ctx, REQUEST_TOPIC, payload);
                } finally {
                    payload.release();
                }
            }
        });
    }
}
