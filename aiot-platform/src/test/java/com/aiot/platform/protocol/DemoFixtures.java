// aiot-platform/src/test/java/com/aiot/platform/protocol/DemoFixtures.java
package com.aiot.platform.protocol;

import com.aiot.platform.core.ProductRevision;

import java.time.Instant;
import java.util.HexFormat;

/** 演示协议测试夹具；Task 4 继续补充帧构造方法。 */
public final class DemoFixtures {

    private DemoFixtures() {}

    public static ProductRevision revision(int frameMaxBytes) {
        return new ProductRevision("tbox-m1", "r3",
            ProductRevision.PayloadFormat.VENDOR_FRAME,
            ProductRevision.WireEncoding.HEX_TEXT,
            frameMaxBytes, "demo-hex", "{}", "{}");
    }

    public static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    public static byte[] telemetry(int seq, Instant deviceTime, int[] ids, int[] rawValues) {
        int size = 1 + 1 + 1 + 2 + 4 + 1 + ids.length * 5 + 2;
        byte[] frame = new byte[size];
        int i = 0;
        frame[i++] = (byte) 0xA1;
        frame[i++] = 1;
        frame[i++] = 1;
        frame[i++] = (byte) (seq >> 8);
        frame[i++] = (byte) seq;
        int seconds = (int) deviceTime.getEpochSecond();
        frame[i++] = (byte) (seconds >> 24);
        frame[i++] = (byte) (seconds >> 16);
        frame[i++] = (byte) (seconds >> 8);
        frame[i++] = (byte) seconds;
        frame[i++] = (byte) ids.length;
        for (int n = 0; n < ids.length; n++) {
            frame[i++] = (byte) ids[n];
            int value = rawValues[n];
            frame[i++] = (byte) (value >> 24);
            frame[i++] = (byte) (value >> 16);
            frame[i++] = (byte) (value >> 8);
            frame[i++] = (byte) value;
        }
        int crc = crc16(frame, 0, i);
        frame[i++] = (byte) (crc >> 8);
        frame[i] = (byte) crc;
        return frame;
    }

    public static int crc16(byte[] bytes, int offset, int length) {
        int crc = 0xFFFF;
        for (int i = offset; i < offset + length; i++) {
            crc ^= (bytes[i] & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 0x8000) != 0 ? ((crc << 1) ^ 0x1021) : (crc << 1);
                crc &= 0xFFFF;
            }
        }
        return crc;
    }
}