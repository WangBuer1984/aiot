// aiot-platform/src/test/java/com/aiot/platform/protocol/FrameGuardTest.java
package com.aiot.platform.protocol;

import com.aiot.platform.core.ProductRevision;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.*;

class FrameGuardTest {

    private final FrameGuard guard = new FrameGuard();

    @Test
    void rejectsOversizedFrameAndOversizedDecompression() throws Exception {
        ProductRevision revision = DemoFixtures.revision(1024);
        assertThrows(FrameRejectedException.class, () -> guard.check(2048, revision));

        byte[] bomb = new byte[64 * 1024];
        Deflater deflater = new Deflater();
        deflater.setInput(bomb);
        deflater.finish();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        while (!deflater.finished()) {
            out.write(buffer, 0, deflater.deflate(buffer));
        }
        deflater.end();

        assertThrows(FrameRejectedException.class, () -> guard.decompressBounded(out.toByteArray(), 1024));
    }
}