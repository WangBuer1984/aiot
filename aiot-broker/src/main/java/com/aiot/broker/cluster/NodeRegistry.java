// aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

/** 节点级心跳：每个 Broker 实例只维护一个带过期时间的键，不按连接续期。 */
public final class NodeRegistry {

    private static final String RESIGN = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
          return redis.call('DEL', KEYS[1])
        end
        return 0
        """;

    private final RedisAsyncCommands<String, String> redis;
    private final NodeIdentity self;
    private final Duration ttl;
    private final String advertisedAddress;
    private volatile boolean announced;

    public NodeRegistry(
        RedisAsyncCommands<String, String> redis, NodeIdentity self, Duration ttl, String advertisedAddress
    ) {
        this.redis = redis;
        this.self = self;
        this.ttl = ttl;
        this.advertisedAddress = advertisedAddress;
    }

    /** 读取其他节点登记的 gRPC 地址；未登记或已过期返回空。 */
    public CompletionStage<String> addressOf(String nodeId) {
        return redis.get(RedisKeys.nodeAddress(nodeId));
    }

    /**
     * 刷新心跳。返回 false 表示上一次写入的心跳已不在 Redis 中（过期或数据丢失），
     * 此时目录中本节点的会话条目可能已被视为离线。
     */
    public CompletionStage<Boolean> beat() {
        boolean first = !announced;
        return redis.setGet(RedisKeys.nodeHeartbeat(self.nodeId()), self.bootId(), SetArgs.Builder.px(ttl.toMillis()))
            .thenCompose(previous -> redis.set(
                    RedisKeys.nodeAddress(self.nodeId()), advertisedAddress, SetArgs.Builder.px(ttl.toMillis()))
                .thenCompose(ignored -> redis.sadd(RedisKeys.NODES, self.nodeId() + ":" + self.bootId())
                    .thenApply(added -> {
                        announced = true;
                        return first || self.bootId().equals(previous);
                    })));
    }

    /** 原子删除本次启动的心跳；迟到的退出不能使新进程离线。 */
    public CompletionStage<Long> resign() {
        return redis.eval(RESIGN, ScriptOutputType.INTEGER,
            new String[]{RedisKeys.nodeHeartbeat(self.nodeId())}, self.bootId());
    }
}
