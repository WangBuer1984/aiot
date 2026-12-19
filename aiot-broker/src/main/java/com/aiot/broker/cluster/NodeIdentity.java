// aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java
package com.aiot.broker.cluster;

import java.util.Objects;

/** nodeId 在重启间保持不变（如 Pod 名），bootId 每次进程启动重新生成，用来识别节点重启。 */
public record NodeIdentity(String nodeId, String bootId) {
    public NodeIdentity {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(bootId, "bootId");
        if (nodeId.isBlank() || nodeId.contains(":") || bootId.isBlank() || bootId.contains(":")) {
            throw new IllegalArgumentException("nodeId and bootId must be non-blank and must not contain ':'");
        }
    }
}
