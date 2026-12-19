// aiot-platform/src/test/java/com/aiot/platform/protocol/DemoProtobufPluginTest.java
package com.aiot.platform.protocol;

import com.aiot.platform.protocol.demo.DemoProtobufPlugin;
import com.aiot.terminal.v1.Demo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DemoProtobufPluginTest {

    @Test
    void decodesProtobufTelemetry() {
        byte[] payload = Demo.Telemetry.newBuilder()
            .setHeader(Demo.Header.newBuilder().setProtocolVersion(1)
                .setMessageId(com.google.protobuf.ByteString.copyFrom(new byte[16]))
                .setDeviceTimeMs(1_797_000_000_000L))
            .addSignals(Demo.Signal.newBuilder().setName("pack.soc").setValue(52.3).setValid(true))
            .build().toByteArray();

        DecodedBatch batch = new DemoProtobufPlugin().decode(payload, DemoFixtures.revision(1024));
        assertEquals(1, batch.size());
        assertEquals("pack.soc", batch.signalNames()[0]);
        assertEquals(52.3, batch.values()[0], 0.0001);
    }
}