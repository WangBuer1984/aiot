// aiot-platform/src/main/java/com/aiot/platform/protocol/demo/DemoProtobufPlugin.java
package com.aiot.platform.protocol.demo;

import com.aiot.platform.core.ProductRevision;
import com.aiot.platform.protocol.DecodedBatch;
import com.aiot.platform.protocol.DownlinkCommand;
import com.aiot.platform.protocol.FrameRejectedException;
import com.aiot.platform.protocol.ProtocolPlugin;
import com.aiot.terminal.v1.Demo;
import com.google.protobuf.InvalidProtocolBufferException;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

/** 演示 Protobuf 插件：消息类型由 Topic 决定，这里只做上行解码。 */
public final class DemoProtobufPlugin implements ProtocolPlugin {

    @Override
    public String id() {
        return "demo-protobuf";
    }

    @Override
    public DecodedBatch decode(byte[] payload, ProductRevision revision) {
        Demo.Telemetry telemetry;
        try {
            telemetry = Demo.Telemetry.parseFrom(payload);
        } catch (InvalidProtocolBufferException e) {
            return decodeEvent(payload, revision);
        }
        if (telemetry.getHeader().getProtocolVersion() != 1 || telemetry.getSignalsCount() == 0) {
            throw new FrameRejectedException("unsupported protobuf telemetry version");
        }
        int count = telemetry.getSignalsCount();
        String[] names = new String[count];
        double[] values = new double[count];
        boolean[] valid = new boolean[count];
        Instant[] times = new Instant[count];
        Instant deviceTime = Instant.ofEpochMilli(telemetry.getHeader().getDeviceTimeMs());
        for (int i = 0; i < count; i++) {
            Demo.Signal signal = telemetry.getSignals(i);
            names[i] = signal.getName();
            values[i] = signal.getValue();
            valid[i] = signal.getValid();
            times[i] = deviceTime;
        }
        return new DecodedBatch(revision.productId(), revision.revision(), names, values, valid, times, count);
    }

    private DecodedBatch decodeEvent(byte[] payload, ProductRevision revision) {
        try {
            Demo.Event event = Demo.Event.parseFrom(payload);
            if (event.getHeader().getProtocolVersion() != 1) {
                throw new FrameRejectedException("unsupported protobuf event version");
            }
            return new DecodedBatch(revision.productId(), revision.revision(),
                new String[]{"event:" + event.getType()}, new double[]{1.0}, new boolean[]{true},
                new Instant[]{Instant.ofEpochMilli(event.getHeader().getDeviceTimeMs())}, 1);
        } catch (InvalidProtocolBufferException e) {
            throw new FrameRejectedException("invalid demo protobuf payload", e);
        }
    }

    @Override
    public byte[] encode(DownlinkCommand command, ProductRevision revision) {
        throw new UnsupportedOperationException("demo protobuf encode is implemented in plan 5");
    }

    @Override
    public Optional<String> extractCorrelation(byte[] payload, ProductRevision revision) {
        try {
            Demo.Telemetry telemetry = Demo.Telemetry.parseFrom(payload);
            return Optional.of(HexFormat.of().formatHex(telemetry.getHeader().getMessageId().toByteArray()));
        } catch (InvalidProtocolBufferException e) {
            return Optional.empty();
        }
    }
}