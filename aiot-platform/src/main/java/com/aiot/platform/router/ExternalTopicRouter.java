// aiot-platform/src/main/java/com/aiot/platform/router/ExternalTopicRouter.java
package com.aiot.platform.router;

import com.aiot.platform.protocol.DecodedBatch;
import com.aiot.platform.v1.SignalBatchProto;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.CompletableFuture;

/** 把解码后的标准信号写入按产品划分的对外 Topic。 */
public final class ExternalTopicRouter {

    private final Producer<String, byte[]> producer;

    public ExternalTopicRouter(Producer<String, byte[]> producer) {
        this.producer = producer;
    }

    public CompletableFuture<Void> route(String scope, String endpointId, DecodedBatch batch) {
        SignalBatchProto.SignalBatch.Builder message = SignalBatchProto.SignalBatch.newBuilder()
            .setScope(scope)
            .setEndpointId(endpointId)
            .setProductId(batch.productId())
            .setProductRevision(batch.revision());
        if (batch.size() > 0 && batch.deviceTimes()[0] != null) {
            message.setDeviceTimeMs(batch.deviceTimes()[0].toEpochMilli());
        }
        for (int i = 0; i < batch.size(); i++) {
            message.addSignals(SignalBatchProto.Signal.newBuilder()
                .setName(batch.signalNames()[i])
                .setValue(batch.values()[i])
                .setValid(batch.valid()[i]));
        }
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            "aiot.uplink." + batch.productId() + ".v1",
            scope + ":" + endpointId,
            message.build().toByteArray());
        CompletableFuture<Void> written = new CompletableFuture<>();
        producer.send(record, (metadata, error) -> {
            if (error != null) written.completeExceptionally(error);
            else written.complete(null);
        });
        return written;
    }
}