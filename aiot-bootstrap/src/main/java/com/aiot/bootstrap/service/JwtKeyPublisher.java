// aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/JwtKeyPublisher.java
package com.aiot.bootstrap.service;

import com.aiot.common.auth.EcKeys;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.interfaces.ECPublicKey;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** 把签发公钥发布到 Redis 的 aiot:jwt:keys；失败只告警，不阻断换票。 */
public final class JwtKeyPublisher {

    public static final String KEYS = "aiot:jwt:keys";
    private static final Logger log = LoggerFactory.getLogger(JwtKeyPublisher.class);

    private final RedisClient client;
    private CompletableFuture<StatefulRedisConnection<String, String>> connection;

    public JwtKeyPublisher(RedisClient client) {
        this.client = client;
    }

    /** 连接与写入全部异步：Redis 不可用时换票不被阻塞，只丢一次公钥发布。 */
    public CompletionStage<Boolean> publish(String kid, ECPublicKey key) {
        return connection()
            .thenCompose(conn -> conn.async().hset(KEYS, kid, EcKeys.toBase64(key)))
            .thenApply(updated -> true)
            .exceptionally(error -> {
                log.warn("Could not publish JWT public key {}: {}", kid, error.toString());
                return false;
            });
    }

    private synchronized CompletableFuture<StatefulRedisConnection<String, String>> connection() {
        if (connection == null) {
            connection = CompletableFuture.supplyAsync(client::connect);
        }
        return connection;
    }

    public synchronized void close() {
        if (connection != null) {
            connection.thenAccept(StatefulRedisConnection::close);
            connection = null;
        }
    }
}