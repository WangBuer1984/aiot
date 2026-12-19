// aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.common.model.SessionKey;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

public final class RedisSessionDirectory implements SessionDirectory {

    private static final Logger log = LoggerFactory.getLogger(RedisSessionDirectory.class);

    // epoch 只在历史连续时递增，丢写后可能重复或变小。所有脚本共用：
    // KEYS = 会话 Hash、本启动实例的会话集合；ARGV = node、boot、会话键、connectionId。
    private static final String REGISTER = """
        local t = redis.call('TIME')
        local nowMs = t[1] * 1000 + math.floor(t[2] / 1000)
        local old = redis.call('HMGET', KEYS[1], 'node', 'boot', 'connectionId', 'epoch')
        local epoch = math.max(tonumber(old[4] or '0') + 1, nowMs)
        if old[1] and old[2] then
          redis.call('SREM', 'aiot:node:' .. old[1] .. ':' .. old[2] .. ':sessions', ARGV[3])
        end
        redis.call('HSET', KEYS[1], 'epoch', string.format('%.0f', epoch),
                   'node', ARGV[1], 'boot', ARGV[2], 'connectionId', ARGV[4])
        redis.call('SADD', KEYS[2], ARGV[3])
        return {epoch, old[1] or '', old[2] or '', old[3] or '', old[4] or ''}
        """;

    // 正常注销必须比较 ARGV[5] 的 epoch；仅丢回包补偿不知道 epoch，按唯一建连令牌清理。
    private static final String REMOVE = """
        local owner = redis.call('HMGET', KEYS[1], 'node', 'boot', 'connectionId', 'epoch')
        if owner[1] ~= ARGV[1] or owner[2] ~= ARGV[2] or owner[3] ~= ARGV[4]
           or (ARGV[5] ~= '' and owner[4] ~= ARGV[5]) then
          return 0
        end
        redis.call('HDEL', KEYS[1], 'node', 'boot', 'connectionId')
        redis.call('SREM', KEYS[2], ARGV[3])
        return 1
        """;

    private record Cleanup(SessionKey key, String connectionId, String epoch) {}

    private static final int MAX_REGISTRATIONS = 4096;
    private static final int MAX_DISCONNECTS = 65536;
    private static final int RECONCILE_BATCH = 64;
    // 写入前预留注册补偿位置；新建连洪峰不能挤占存量连接的注销重试配额。
    private final Semaphore registrations = new Semaphore(MAX_REGISTRATIONS);
    private final Semaphore disconnects = new Semaphore(MAX_DISCONNECTS);
    private final ArrayBlockingQueue<Cleanup> pending = new ArrayBlockingQueue<>(MAX_REGISTRATIONS + MAX_DISCONNECTS);
    private final RedisAsyncCommands<String, String> redis;
    private final NodeIdentity self;
    private final String nodeSessionsKey;

    public RedisSessionDirectory(RedisAsyncCommands<String, String> redis, NodeIdentity self) {
        this.redis = redis;
        this.self = self;
        this.nodeSessionsKey = RedisKeys.nodeSessions(self);
    }

    @Override
    public CompletionStage<Registration> register(SessionKey key, UUID connectionId) {
        Cleanup attempt = new Cleanup(key, connectionId.toString(), "");
        if (!registrations.tryAcquire()) {
            return CompletableFuture.failedFuture(new RejectedExecutionException("directory reconciliation backlog full"));
        }
        CompletionStage<Registration> registration;
        try {
            registration = redis.<List<Object>>eval(
                REGISTER, ScriptOutputType.MULTI, new String[]{RedisKeys.session(key), nodeSessionsKey},
                self.nodeId(), self.bootId(), key.canonicalKey(), attempt.connectionId()
            ).thenApply(reply -> {
                String rawPreviousEpoch = (String) reply.get(4);
                long previousEpoch = rawPreviousEpoch == null || rawPreviousEpoch.isBlank()
                    ? 0L : Long.parseLong(rawPreviousEpoch);
                return new Registration((Long) reply.get(0), (String) reply.get(1),
                    (String) reply.get(2), (String) reply.get(3), previousEpoch);
            });
        } catch (RuntimeException failure) {
            registration = CompletableFuture.failedFuture(failure);
        }
        return registration.whenComplete((result, error) -> {
            if (error == null) {
                registrations.release();
            } else {
                remove(attempt, true);
            }
        }).toCompletableFuture().minimalCompletionStage();
    }

    @Override
    public CompletionStage<Optional<SessionOwner>> lookup(SessionKey key) {
        return redis.hgetall(RedisKeys.session(key)).thenApply(fields -> {
            String node = fields.get("node");
            String boot = fields.get("boot");
            String connectionId = fields.get("connectionId");
            String epoch = fields.get("epoch");
            if (node == null || boot == null || connectionId == null || epoch == null) {
                return Optional.<SessionOwner>empty();
            }
            try {
                return Optional.of(new SessionOwner(node, boot, UUID.fromString(connectionId), Long.parseLong(epoch)));
            } catch (IllegalArgumentException e) {
                return Optional.<SessionOwner>empty();
            }
        });
    }

    @Override
    public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId) {
        return remove(new Cleanup(key, connectionId.toString(), Long.toString(epoch)), false);
    }

    private CompletionStage<Boolean> remove(Cleanup attempt, boolean reserved) {
        CompletionStage<Boolean> removal;
        try {
            removal = redis.<Long>eval(
                REMOVE, ScriptOutputType.INTEGER, new String[]{RedisKeys.session(attempt.key()), nodeSessionsKey},
                self.nodeId(), self.bootId(), attempt.key().canonicalKey(), attempt.connectionId(), attempt.epoch()
            ).thenApply(removed -> removed == 1L);
        } catch (RuntimeException failure) {
            removal = CompletableFuture.failedFuture(failure);
        }
        return removal.whenComplete((removed, error) -> {
            if (error != null) {
                if (reserved || disconnects.tryAcquire()) {
                    pending.add(attempt);
                } else {
                    log.error("Disconnect retry backlog full; owner requires reconciliation: {}", attempt, error);
                }
            } else if (reserved) {
                // 已清理或归属已变更，均无需重试。
                (attempt.epoch().isEmpty() ? registrations : disconnects).release();
            }
        }).toCompletableFuture().minimalCompletionStage();
    }

    /** 由 Broker 定期调用。先取出一批再异步重试，避免断网时在同一轮反复处理同一令牌。 */
    public void reconcile() {
        reconcile(RECONCILE_BATCH);
    }

    public void reconcile(int batchSize) {
        int size = Math.max(1, batchSize);
        var batch = new ArrayList<Cleanup>(size);
        pending.drainTo(batch, size);
        batch.forEach(attempt -> remove(attempt, true));
    }
}
