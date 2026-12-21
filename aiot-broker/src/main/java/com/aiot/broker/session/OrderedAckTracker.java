// aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java
package com.aiot.broker.session;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class OrderedAckTracker<T> {

    private final int maxInFlight;
    private long nextRxSeq = 1L;
    private long nextAckSeq = 1L;
    private final Map<Long, T> pending = new HashMap<>();
    private final Map<Long, Boolean> completed = new HashMap<>();

    public OrderedAckTracker(int maxInFlight) {
        if (maxInFlight <= 0) {
            throw new IllegalArgumentException("maxInFlight must be positive");
        }
        this.maxInFlight = maxInFlight;
    }

    public long register(T delivery) {
        if (pending.size() >= maxInFlight) {
            throw new IllegalStateException("In-flight QoS 1 window full: " + maxInFlight);
        }
        long seq = nextRxSeq++;
        pending.put(seq, delivery);
        return seq;
    }

    public List<T> markPersisted(long rxSeq) {
        if (!pending.containsKey(rxSeq)) {
            return List.of();
        }
        completed.put(rxSeq, Boolean.TRUE);
        List<T> ready = new ArrayList<>();
        while (Boolean.TRUE.equals(completed.get(nextAckSeq))) {
            completed.remove(nextAckSeq);
            ready.add(pending.remove(nextAckSeq));
            nextAckSeq++;
        }
        return ready;
    }

    public int inFlightCount() {
        return pending.size();
    }
}
