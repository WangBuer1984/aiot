// aiot-platform/src/main/java/com/aiot/platform/consumer/UplinkConsumer.java
package com.aiot.platform.consumer;

import com.aiot.platform.core.ProductRevision;
import com.aiot.platform.core.ProductRevisionMapper;
import com.aiot.platform.protocol.FrameGuard;
import com.aiot.platform.protocol.FrameRejectedException;
import com.aiot.platform.protocol.PluginRegistry;
import com.aiot.platform.router.ExternalTopicRouter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

/** 单条上行记录的处理：按记录头修订解码并写出；失败写死信。 */
public final class UplinkConsumer {

    public static final String DLQ_TOPIC = "aiot.ingress.dlq.v1";
    private static final Logger log = LoggerFactory.getLogger(UplinkConsumer.class);

    private final ProductRevisionMapper revisions;
    private final PluginRegistry plugins;
    private final FrameGuard guard;
    private final ExternalTopicRouter router;
    private final Producer<String, byte[]> dlq;

    public UplinkConsumer(
        ProductRevisionMapper revisions, PluginRegistry plugins, FrameGuard guard,
        ExternalTopicRouter router, Producer<String, byte[]> dlq
    ) {
        this.revisions = revisions;
        this.plugins = plugins;
        this.guard = guard;
        this.router = router;
        this.dlq = dlq;
    }

    /** 返回 true 表示已成功写出，调用方可以提交偏移。 */
    public boolean process(ConsumerRecord<String, byte[]> record) {
        try {
            String productId = header(record, "productId");
            String revisionId = header(record, "productRevision");
            ProductRevision revision = revisions.find(productId, revisionId)
                .orElseThrow(() -> new FrameRejectedException("unknown product revision"));
            guard.check(record.value().length, revision);
            var plugin = plugins.find(revision.pluginId())
                .orElseThrow(() -> new FrameRejectedException("unknown protocol plugin"));
            var batch = plugin.decode(record.value(), revision);
            String[] key = record.key().split(":", 2);
            if (key.length != 2) {
                throw new FrameRejectedException("invalid partition key");
            }
            router.route(key[0], key[1], batch).get();
            return true;
        } catch (Exception error) {
            log.warn("Uplink record rejected: {}", error.toString());
            deadLetter(record, error);
            return false;
        }
    }

    private void deadLetter(ConsumerRecord<String, byte[]> record, Exception error) {
        String reason = error instanceof FrameRejectedException ? "FRAME_REJECTED" : "DECODE_FAILED";
        ProducerRecord<String, byte[]> dead = new ProducerRecord<>(DLQ_TOPIC, record.key(), record.value());
        dead.headers().add(new RecordHeader("reason", reason.getBytes(StandardCharsets.UTF_8)));
        dead.headers().add(new RecordHeader("error", error.toString().getBytes(StandardCharsets.UTF_8)));
        dlq.send(dead);
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null) throw new FrameRejectedException("missing header: " + name);
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}