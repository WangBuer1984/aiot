// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.Range;
import io.lettuce.core.api.async.RedisAsyncCommands;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** 吊销名单的本地内存副本。建连时只查内存；Redis 不可用时沿用上一次同步的结果。 */
public final class RevocationCache implements RevocationCheck {

    private static final Logger log = LoggerFactory.getLogger(RevocationCache.class);

    private final RedisAsyncCommands<String, String> redis;
    private final Clock clock;
    private volatile Set<String> revoked = Set.of();

    public RevocationCache(RedisAsyncCommands<String, String> redis, Clock clock) {
        this.redis = redis;
        this.clock = clock;
    }

    public CompletionStage<Integer> refresh() {
        // 键不存在多半是 Redis 故障切换丢数据，不能把内存快照清空，否则被吊销终端立刻能重连。
        // 键存在但成员全部过期时才允许清空；平台删除整个键不在约定内，需显式重建。
        return redis.exists(RedisKeys.JWT_REVOKED).thenCompose(exists -> {
            if (exists == 0L) {
                log.warn("JWT revocation key missing; keeping last snapshot of {} entries", revoked.size());
                return CompletableFuture.completedFuture(revoked.size());
            }
            Range<Long> notYetExpired = Range.from(Range.Boundary.excluding(clock.millis()), Range.Boundary.unbounded());
            return redis.zrangebyscore(RedisKeys.JWT_REVOKED, notYetExpired).thenApply(members -> {
                revoked = Set.copyOf(members);
                return members.size();
            });
        });
    }

    @Override
    public boolean isRevoked(String endpointId, String jti) {
        Set<String> snapshot = revoked;
        return snapshot.contains("e:" + endpointId) || snapshot.contains("j:" + jti);
    }
}
