// aiot-platform/src/test/java/com/aiot/platform/consumer/UplinkConsumerTest.java
package com.aiot.platform.consumer;

import com.aiot.platform.core.ProductRevision;
import com.aiot.platform.core.ProductRevisionMapper;
import com.aiot.platform.protocol.DemoFixtures;
import com.aiot.platform.protocol.FrameGuard;
import com.aiot.platform.protocol.PluginRegistry;
import com.aiot.platform.protocol.demo.DemoHexPlugin;
import com.aiot.platform.router.ExternalTopicRouter;
import com.aiot.platform.v1.SignalBatchProto;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class UplinkConsumerTest {

    private final MockProducer<String, byte[]> external =
        new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
    private final MockProducer<String, byte[]> dlq =
        new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
    private final ProductRevisionMapper revisions = mock(ProductRevisionMapper.class);
    private final UplinkConsumer consumer = new UplinkConsumer(
        revisions,
        new PluginRegistry(List.of(new DemoHexPlugin())),
        new FrameGuard(),
        new ExternalTopicRouter(external),
        dlq);

    @Test
    void decodesTelemetryIntoProductExternalTopic() {
        when(revisions.find("tbox-m1", "r3")).thenReturn(Optional.of(DemoFixtures.revision(1024)));
        byte[] frame = DemoFixtures.telemetry(7, Instant.parse("2026-12-19T00:00:00Z"),
            new int[]{1, 3}, new int[]{523, 0x7FFFFFFF});

        assertTrue(consumer.process(record(frame)));

        ProducerRecord<String, byte[]> out = external.history().getFirst();
        assertEquals("aiot.uplink.tbox-m1.v1", out.topic());
        assertEquals("prod:tbox-01", out.key());
        try {
            var batch = SignalBatchProto.SignalBatch.parseFrom(out.value());
            assertEquals(2, batch.getSignalsCount());
            assertEquals("pack.soc", batch.getSignals(0).getName());
            assertEquals(52.3, batch.getSignals(0).getValue(), 0.0001);
            assertFalse(batch.getSignals(1).getValid());
        } catch (Exception e) {
            fail(e);
        }
    }

    @Test
    void unknownRevisionGoesToDeadLetter() {
        when(revisions.find("tbox-m1", "r9")).thenReturn(Optional.empty());
        byte[] frame = DemoFixtures.telemetry(7, Instant.now(), new int[]{1}, new int[]{1});

        assertFalse(consumer.process(record(frame, "r9")));

        assertEquals(UplinkConsumer.DLQ_TOPIC, dlq.history().getFirst().topic());
        assertEquals("FRAME_REJECTED",
            new String(dlq.history().getFirst().headers().lastHeader("reason").value(), StandardCharsets.UTF_8));
        assertTrue(external.history().isEmpty());
    }

    private static ConsumerRecord<String, byte[]> record(byte[] frame) {
        return record(frame, "r3");
    }

    private static ConsumerRecord<String, byte[]> record(byte[] frame, String revision) {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
            "aiot.ingress.telemetry.v1", 0, 0L, "prod:tbox-01",
            DemoFixtures.hex(frame).getBytes(StandardCharsets.US_ASCII));
        record.headers().add(new RecordHeader("kind", "uplink".getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("productId", "tbox-m1".getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("productRevision", revision.getBytes(StandardCharsets.UTF_8)));
        return record;
    }
}