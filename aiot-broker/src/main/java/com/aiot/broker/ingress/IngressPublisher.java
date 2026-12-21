// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.model.RawIngressEvent;

import java.util.concurrent.CompletableFuture;

public interface IngressPublisher {

    /** 只有返回的 Future 正常完成才代表 Kafka 已确认写入。 */
    CompletableFuture<PublishReceipt> publish(RawIngressEvent event);

    record PublishReceipt(String topic, int partition, long offset) {}
}
