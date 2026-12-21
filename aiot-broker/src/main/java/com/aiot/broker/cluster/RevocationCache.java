// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.ScoredValue;
import io.lettuce.core.Range;
import io.lettuce.core.api.async.RedisAsyncCommands;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** 吊销名单的本地内存副本。建连时只查内存；Redis 不可用时沿用上一次同步的结果。 */
public final class RevocationCache implements RevocationCheck {

    private static final Logger log = LoggerFactory.getLogger(RevocationCache.class);

    private final RedisAsyncCommands<String, String> redis;
    private final Clock clock;
    private volatile Map<String, Long> revoked = Map.of();

    public RevocationCache(RedisAsyncCommands<String, String> redis, Clock clock) {
        this.redis = redis;
        this.clock = clock;
    }

    public CompletionStage<Integer> refresh() {
        long now = clock.millis();
        // 键不存在可能是 Redis 丢数据，也可能是清理命令删掉了最后一个过期成员：
        // 保留尚未到期的成员、丢掉已过期的，两种原因都不会让吊销永久冻结。
        return redis.exists(RedisKeys.JWT_REVOKED).thenCompose(exists -> {
            if (exists == 0L) {
                Map<String, Long> kept = new HashMap<>();
                revoked.forEach((member, until) -> {
                    if (until > now) kept.put(member, until);
                });
                if (kept.size() != revoked.size()) {
                    log.info("Dropped {} expired revocations after the key disappeared", revoked.size() - kept.size());
                } else if (!kept.isEmpty()) {
                    log.warn("JWT revocation key missing; keeping {} unexpired entries", kept.size());
                }
                revoked = Map.copyOf(kept);
                return CompletableFuture.completedFuture(kept.size());
            }
            Range<Long> notYetExpired = Range.from(Range.Boundary.excluding(now), Range.Boundary.unbounded());
            return redis.zrangebyscoreWithScores(RedisKeys.JWT_REVOKED, notYetExpired).thenApply(entries -> {
                Map<String, Long> next = new HashMap<>();
                for (ScoredValue<String> entry : entries) {
                    next.put(entry.getValue(), (long) entry.getScore());
                }
                revoked = Map.copyOf(next);
                return next.size();
            });
        });
    }

    @Override
    public boolean isRevoked(String endpointId, String jti) {
        Map<String, Long> snapshot = revoked;
        return snapshot.containsKey("e:" + endpointId) || snapshot.containsKey("j:" + jti);
    }
}
