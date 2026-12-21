// aiot-broker/src/main/java/com/aiot/broker/downlink/DeliveryResultCache.java
package com.aiot.broker.downlink;

import com.aiot.contract.v1.DeliverStatus;

import java.util.LinkedHashMap;
import java.util.Optional;

/** 有界派发结果缓存；Broker 重启后为空，查询一律返回 UNKNOWN。 */
public final class DeliveryResultCache {

    public record Cached(DeliverStatus status, String reason) {}

    private static final int DEFAULT_MAX_ENTRIES = 100_000;

    private final int maxEntries;
    private final LinkedHashMap<String, Cached> entries;

    public DeliveryResultCache() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public DeliveryResultCache(int maxEntries) {
        if (maxEntries <= 0) throw new IllegalArgumentException("maxEntries must be positive");
        this.maxEntries = maxEntries;
        this.entries = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(java.util.Map.Entry<String, Cached> eldest) {
                return size() > DeliveryResultCache.this.maxEntries;
            }
        };
    }

    public synchronized void put(String deliveryId, DeliverStatus status, String reason) {
        entries.put(deliveryId, new Cached(status, reason == null ? "" : reason));
    }

    public synchronized Optional<Cached> get(String deliveryId) {
        return Optional.ofNullable(entries.get(deliveryId));
    }

    public synchronized int size() {
        return entries.size();
    }
}
