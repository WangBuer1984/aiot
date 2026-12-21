// aiot-platform/src/main/java/com/aiot/platform/core/ProductSnapshotPublisher.java
package com.aiot.platform.core;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** 把不可变产品修订快照发布到 Redis Hash aiot:product:{productId}。 */
public final class ProductSnapshotPublisher {

    private static final Logger log = LoggerFactory.getLogger(ProductSnapshotPublisher.class);

    private final RedisClient client;
    private CompletableFuture<StatefulRedisConnection<String, String>> connection;

    public ProductSnapshotPublisher(RedisClient client) {
        this.client = client;
    }

    public CompletionStage<Boolean> publish(ProductRevision revision) {
        String json = "{\"productId\":\"" + revision.productId() + "\",\"revision\":\"" + revision.revision()
            + "\",\"format\":\"" + revision.format() + "\",\"wireEncoding\":\"" + revision.wireEncoding()
            + "\",\"frameMaxBytes\":" + revision.frameMaxBytes() + ",\"pluginId\":\"" + revision.pluginId() + "\"}";
        return connection()
            .thenCompose(conn -> conn.async().hset("aiot:product:" + revision.productId(),
                revision.revision(), json))
            .thenApply(updated -> true)
            .exceptionally(error -> {
                log.warn("Could not publish product revision {}:{}: {}",
                    revision.productId(), revision.revision(), error.toString());
                return false;
            });
    }

    private synchronized CompletableFuture<StatefulRedisConnection<String, String>> connection() {
        if (connection == null) {
            connection = CompletableFuture.supplyAsync(client::connect);
        }
        return connection;
    }
}