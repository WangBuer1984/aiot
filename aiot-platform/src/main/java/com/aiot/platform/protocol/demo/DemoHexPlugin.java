// aiot-platform/src/main/java/com/aiot/platform/protocol/demo/DemoHexPlugin.java
package com.aiot.platform.protocol.demo;

import com.aiot.platform.core.ProductRevision;
import com.aiot.platform.protocol.DecodedBatch;
import com.aiot.platform.protocol.DownlinkCommand;
import com.aiot.platform.protocol.FrameRejectedException;
import com.aiot.platform.protocol.ProtocolPlugin;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

/**
 * 演示厂商 HEX 插件：平台自拟的小协议，只用于联调、测试和压测，不接在网车辆。
 * 帧：0xA1、version、type、seq(2)、deviceTime(4)、count、[id, int32 value]*、CRC16。
 */
public final class DemoHexPlugin implements ProtocolPlugin {

    private static final int MAGIC = 0xA1;

    @Override
    public String id() {
        return "demo-hex";
    }

    @Override
    public DecodedBatch decode(byte[] payload, ProductRevision revision) {
        byte[] frame = revision.wireEncoding() == ProductRevision.WireEncoding.HEX_TEXT
            ? decodeHex(payload) : payload;
        if (frame.length < 12 || (frame[0] & 0xFF) != MAGIC || frame[1] != 1 || frame[2] != 1) {
            throw new FrameRejectedException("invalid demo frame header");
        }
        int seq = ((frame[3] & 0xFF) << 8) | (frame[4] & 0xFF);
        int seconds = ((frame[5] & 0xFF) << 24) | ((frame[6] & 0xFF) << 16)
            | ((frame[7] & 0xFF) << 8) | (frame[8] & 0xFF);
        int count = frame[9] & 0xFF;
        if (frame.length != 12 + count * 5) {
            throw new FrameRejectedException("demo frame length mismatch");
        }
        int expectedCrc = ((frame[frame.length - 2] & 0xFF) << 8) | (frame[frame.length - 1] & 0xFF);
        if (crc16(frame, frame.length - 2) != expectedCrc) {
            throw new FrameRejectedException("demo frame crc mismatch");
        }

        String[] names = new String[count];
        double[] values = new double[count];
        boolean[] valid = new boolean[count];
        Instant[] times = new Instant[count];
        Instant deviceTime = Instant.ofEpochSecond(seconds);
        int offset = 10;
        for (int i = 0; i < count; i++) {
            int id = frame[offset++] & 0xFF;
            int raw = ((frame[offset] & 0xFF) << 24) | ((frame[offset + 1] & 0xFF) << 16)
                | ((frame[offset + 2] & 0xFF) << 8) | (frame[offset + 3] & 0xFF);
            offset += 4;
            switch (id) {
                case 1 -> {
                    names[i] = "pack.soc";
                    values[i] = raw / 10.0;
                    valid[i] = raw != 0xFFFF;
                }
                case 2 -> {
                    names[i] = "pack.voltage";
                    values[i] = raw / 100.0;
                    valid[i] = true;
                }
                case 3 -> {
                    names[i] = "pack.temperature";
                    values[i] = raw - 40.0;
                    valid[i] = raw != 0x7FFFFFFF;
                }
                default -> throw new FrameRejectedException("unknown demo signal id: " + id);
            }
            times[i] = deviceTime;
        }
        return new DecodedBatch(revision.productId(), revision.revision(), names, values, valid, times, count);
    }

    @Override
    public byte[] encode(DownlinkCommand command, ProductRevision revision) {
        throw new UnsupportedOperationException("demo hex encode is implemented in plan 5");
    }

    @Override
    public Optional<String> extractCorrelation(byte[] payload, ProductRevision revision) {
        byte[] frame = revision.wireEncoding() == ProductRevision.WireEncoding.HEX_TEXT
            ? decodeHex(payload) : payload;
        if (frame.length < 5) return Optional.empty();
        return Optional.of(Integer.toString(((frame[3] & 0xFF) << 8) | (frame[4] & 0xFF)));
    }

    private static byte[] decodeHex(byte[] payload) {
        try {
            return HexFormat.of().parseHex(new String(payload, StandardCharsets.US_ASCII));
        } catch (IllegalArgumentException e) {
            throw new FrameRejectedException("invalid hex payload", e);
        }
    }

    private static int crc16(byte[] bytes, int length) {
        int crc = 0xFFFF;
        for (int i = 0; i < length; i++) {
            crc ^= (bytes[i] & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 0x8000) != 0 ? ((crc << 1) ^ 0x1021) : (crc << 1);
                crc &= 0xFFFF;
            }
        }
        return crc;
    }
}