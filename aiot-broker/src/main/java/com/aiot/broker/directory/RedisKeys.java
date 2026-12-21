// aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.common.model.SessionKey;

/** Broker 与平台共用的 Redis 键约定。会话目录要求 Redis 为主从加自动故障切换，不使用 Redis Cluster。 */
public final class RedisKeys {

    /** Set：成员为 nodeId:bootId，登记所有出现过的节点启动实例。 */
    public static final String NODES = "aiot:nodes";
    /** Hash：kid -> Base64(X.509 SubjectPublicKeyInfo)。 */
    public static final String JWT_KEYS = "aiot:jwt:keys";
    /** Sorted Set：成员为 e:{endpointId} 或 j:{jti}，分值为失效时间的 UTC 毫秒。 */
    public static final String JWT_REVOKED = "aiot:jwt:revoked";

    private RedisKeys() {}

    /** Hash：epoch、node、boot、connectionId（UUID 字符串）。断连后只保留 epoch。 */
    public static String session(SessionKey key) {
        return "aiot:session:" + key.canonicalKey();
    }

    /** String：值为 bootId，带过期时间。 */
    public static String nodeHeartbeat(String nodeId) {
        return "aiot:node:" + nodeId + ":hb";
    }

    /** String：值为该节点的 gRPC 地址 host:port，与心跳同 TTL。 */
    public static String nodeAddress(String nodeId) {
        return "aiot:node:" + nodeId + ":addr";
    }

    /** Set：该节点本次启动持有的会话键。与 register 脚本内拼接的键必须一致。 */
    public static String nodeSessions(NodeIdentity node) {
        return "aiot:node:" + node.nodeId() + ":" + node.bootId() + ":sessions";
    }
}
