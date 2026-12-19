// aiot-broker/src/main/java/com/aiot/broker/cluster/SelfProtection.java
package com.aiot.broker.cluster;

import java.time.Clock;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 节点自保护的四个独立阈值：连接数、建连速率、Netty 堆外内存、Kafka 在途。
 * 任一维度超限时就绪探针失败，新 CONNECT 被拒绝；存量连接不受影响。
 */
public final class SelfProtection {

    private final Clock clock;
    private final int maxConnections;
    private final int maxConnectRatePerSecond;
    private final long maxOffHeapBytes;
    private final int maxKafkaInFlight;

    private final AtomicLong connections = new AtomicLong();
    private volatile long offHeapBytes;
    private volatile int kafkaInFlight;
    private long windowStartMs;
    private int connectsInWindow;

    public SelfProtection(
        Clock clock,
        int maxConnections,
        int maxConnectRatePerSecond,
        long maxOffHeapBytes,
        int maxKafkaInFlight
    ) {
        this.clock = clock;
        this.maxConnections = maxConnections;
        this.maxConnectRatePerSecond = maxConnectRatePerSecond;
        this.maxOffHeapBytes = maxOffHeapBytes;
        this.maxKafkaInFlight = maxKafkaInFlight;
        this.windowStartMs = clock.millis();
    }

    /** 建连准入；失败不计数，调用方应返回 0x03 并关闭连接。 */
    public synchronized boolean tryConnect() {
        long now = clock.millis();
        if (now - windowStartMs >= 1_000L) {
            windowStartMs = now;
            connectsInWindow = 0;
        }
        if (connections.get() >= maxConnections || connectsInWindow >= maxConnectRatePerSecond
            || offHeapBytes >= maxOffHeapBytes || kafkaInFlight >= maxKafkaInFlight) {
            return false;
        }
        connectsInWindow++;
        connections.incrementAndGet();
        return true;
    }

    public void onDisconnect() {
        connections.updateAndGet(current -> current > 0 ? current - 1 : 0L);
    }

    public boolean isReady() {
        return connections.get() < maxConnections
            && connectsInWindow < maxConnectRatePerSecond
            && offHeapBytes < maxOffHeapBytes
            && kafkaInFlight < maxKafkaInFlight;
    }

    public void recordKafkaInFlight(int inFlight) {
        this.kafkaInFlight = inFlight;
    }

    public void recordOffHeapBytes(long bytes) {
        this.offHeapBytes = bytes;
    }

    public long connections() {
        return connections.get();
    }

    public int connectsInWindow() {
        return connectsInWindow;
    }

    public int kafkaInFlight() {
        return kafkaInFlight;
    }

    public long offHeapBytes() {
        return offHeapBytes;
    }
}
