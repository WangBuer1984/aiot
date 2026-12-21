// aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.interfaces.ECPublicKey;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/** 把 Redis 中发布的 JWT 公钥同步到验签器的内存表，验签本身不访问 Redis。 */
public final class JwtKeyRefresher {

    private static final Logger log = LoggerFactory.getLogger(JwtKeyRefresher.class);

    private final RedisAsyncCommands<String, String> redis;
    private final DeviceJwtVerifier verifier;
    private volatile boolean warnedEmpty;

    public JwtKeyRefresher(RedisAsyncCommands<String, String> redis, DeviceJwtVerifier verifier) {
        this.redis = redis;
        this.verifier = verifier;
    }

    public CompletionStage<Integer> refresh() {
        return redis.hgetall(RedisKeys.JWT_KEYS).thenApply(published -> {
            Map<String, ECPublicKey> keys = new HashMap<>();
            published.forEach((kid, base64Der) -> {
                try {
                    keys.put(kid, EcKeys.publicKeyFromBase64(base64Der));
                } catch (IllegalArgumentException e) {
                    log.warn("Ignoring unparsable JWT public key kid={}", kid);
                }
            });
            // 读到空表多半是 Redis 数据丢失，保留现有公钥，避免全网终端同时无法建连。
            // 紧急吊销签名密钥时不能只删空 Hash：先发布替代 kid，再删除旧的 kid。
            if (keys.isEmpty()) {
                if (!warnedEmpty) {
                    warnedEmpty = true;
                    log.warn("Published JWT key set is empty; keeping {} existing keys. Rotate to a replacement kid instead of emptying the hash.", verifier.keyCount());
                }
            } else {
                warnedEmpty = false;
                verifier.replaceKeys(keys);
            }
            return keys.size();
        });
    }
}
