// aiot-platform/src/main/java/com/aiot/platform/protocol/FrameGuard.java
package com.aiot.platform.protocol;

import com.aiot.platform.core.ProductRevision;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.InflaterInputStream;

/** 帧长与解压膨胀护栏；超限一律抛 FrameRejectedException。 */
public final class FrameGuard {

    public void check(int declaredBytes, ProductRevision revision) {
        if (declaredBytes > revision.frameMaxBytes()) {
            throw new FrameRejectedException("frame too large: " + declaredBytes + " > " + revision.frameMaxBytes());
        }
    }

    public byte[] decompressBounded(byte[] compressed, int maxBytes) {
        try (InflaterInputStream in = new InflaterInputStream(new ByteArrayInputStream(compressed));
             ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(1024, maxBytes))) {
            byte[] buffer = new byte[1024];
            int total = 0;
            int read;
            while ((read = in.read(buffer)) != -1) {
                total += read;
                if (total > maxBytes) {
                    throw new FrameRejectedException("decompressed payload exceeds " + maxBytes + " bytes");
                }
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new FrameRejectedException("invalid compressed payload", e);
        }
    }
}