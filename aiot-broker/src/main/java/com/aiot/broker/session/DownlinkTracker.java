// aiot-broker/src/main/java/com/aiot/broker/session/DownlinkTracker.java
package com.aiot.broker.session;

import java.util.BitSet;

/** 单连接下行 QoS 1 的 MQTT Packet ID 分配与回收，只在 SessionActor 内使用。 */
public final class DownlinkTracker {

    private final BitSet inFlight = new BitSet(65536);
    private int next = 1;

    /** 返回 1～65535 的空闲 Packet ID；全部占用时抛 IllegalStateException。 */
    public int acquire() {
        for (int i = 0; i < 65535; i++) {
            int candidate = next;
            next = candidate == 65535 ? 1 : candidate + 1;
            if (!inFlight.get(candidate)) {
                inFlight.set(candidate);
                return candidate;
            }
        }
        throw new IllegalStateException("downlink packet ids exhausted");
    }

    public void release(int packetId) {
        if (packetId >= 1 && packetId <= 65535) {
            inFlight.clear(packetId);
        }
    }

    public int inFlight() {
        return inFlight.cardinality();
    }
}
