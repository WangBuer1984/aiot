// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.Range;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Clock;
import java.util.Set;
import java.util.concurrent.CompletionStage;

/** 吊销名单的本地内存副本。建连时只查内存；Redis 不可用时沿用上一次同步的结果。 */
public final class RevocationCache implements RevocationCheck {

    private final RedisAsyncCommands<String, String> redis;
    private final Clock clock;
    private volatile Set<String> revoked = Set.of();

    public RevocationCache(RedisAsyncCommands<String, String> redis, Clock clock) {
        this.redis = redis;
        this.clock = clock;
    }

    public CompletionStage<Integer> refresh() {
        Range<Long> notYetExpired = Range.from(Range.Boundary.excluding(clock.millis()), Range.Boundary.unbounded());
        return redis.zrangebyscore(RedisKeys.JWT_REVOKED, notYetExpired).thenApply(members -> {
            revoked = Set.copyOf(members);
            return members.size();
        });
    }

    @Override
    public boolean isRevoked(String endpointId, String jti) {
        Set<String> snapshot = revoked;
        return snapshot.contains("e:" + endpointId) || snapshot.contains("j:" + jti);
    }
}
