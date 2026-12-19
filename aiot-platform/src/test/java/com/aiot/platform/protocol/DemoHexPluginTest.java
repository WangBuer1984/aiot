// aiot-platform/src/test/java/com/aiot/platform/protocol/DemoHexPluginTest.java
package com.aiot.platform.protocol;

import com.aiot.platform.protocol.demo.DemoHexPlugin;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class DemoHexPluginTest {

    private final DemoHexPlugin plugin = new DemoHexPlugin();

    @Test
    void decodesTelemetryWithScaleOffsetAndInvalidCode() {
        byte[] frame = DemoFixtures.telemetry(7, Instant.parse("2026-12-19T00:00:00Z"),
            new int[]{1, 2, 3}, new int[]{523, 40012, 0x7FFFFFFF});
        DecodedBatch batch = plugin.decode(
            DemoFixtures.hex(frame).getBytes(StandardCharsets.US_ASCII), DemoFixtures.revision(1024));

        assertEquals(3, batch.size());
        assertEquals("pack.soc", batch.signalNames()[0]);
        assertEquals(52.3, batch.values()[0], 0.0001);
        assertTrue(batch.valid()[0]);
        assertEquals(400.12, batch.values()[1], 0.0001);
        assertFalse(batch.valid()[2]);
    }

    @Test
    void rejectsBadCrcAndOddHex() {
        byte[] frame = DemoFixtures.telemetry(7, Instant.now(), new int[]{1}, new int[]{1});
        frame[frame.length - 1] ^= 0x01;
        assertThrows(FrameRejectedException.class, () -> plugin.decode(
            DemoFixtures.hex(frame).getBytes(StandardCharsets.US_ASCII), DemoFixtures.revision(1024)));
        assertThrows(FrameRejectedException.class, () -> plugin.decode(
            "ABC".getBytes(StandardCharsets.US_ASCII), DemoFixtures.revision(1024)));
    }
}