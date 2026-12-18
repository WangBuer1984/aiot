// aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java
package com.aiot.broker.transport;

import com.aiot.common.model.IngressPriority;

import java.time.Duration;
import java.util.EnumMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/** 每节点一份。各等级独立 CAS，条数和字节作为同一快照更新，不阻塞 EventLoop。 */
public final class IngressBudget {
    public record Limits(int localCount, int localBytes, int nodeCount, int nodeBytes) {
        public Limits {
            if (localCount <= 0 || localBytes <= 0 || nodeCount <= 0 || nodeBytes <= 0) {
                throw new IllegalArgumentException("limits must be positive");
            }
        }
    }

    private record Usage(int count, int bytes) {}
    private final class Lane {
        final Limits limits;
        final AtomicReference<Usage> used = new AtomicReference<>(new Usage(0, 0));

        Lane(Limits limits) {
            this.limits = limits;
        }

        boolean take(int bytes) {
            Usage before;
            do {
                before = used.get();
                if (before.count >= limits.nodeCount || bytes > limits.nodeBytes - before.bytes) return false;
            } while (!used.compareAndSet(before, new Usage(before.count + 1, before.bytes + bytes)));
            return true;
        }
    }

    private final EnumMap<IngressPriority, Lane> lanes = new EnumMap<>(IngressPriority.class);
    private final int maxCount;
    private final long timeoutNanos;
    private final LongAdder dropped = new LongAdder();
    private final int qos0Rate;
    private final int qos0Burst;

    /** 测试与装配默认：单连接 QoS 0 约 200 条/秒，突发容量 200。 */
    public static IngressBudget defaults(int maxCount) {
        return defaults(maxCount, 200, 200);
    }

    public static IngressBudget defaults(int maxCount, int qos0Rate, int qos0Burst) {
        int quarter = Math.max(1, maxCount / 4);
        int mib = 1024 * 1024;
        return new IngressBudget(maxCount, Duration.ofSeconds(20),
            new Limits(quarter, mib / 2, 4096, 32 * mib),
            new Limits(Math.max(1, maxCount - 2 * quarter), 2 * mib, 8192, 96 * mib),
            new Limits(quarter, mib, 2048, 32 * mib),
            qos0Rate, qos0Burst);
    }

    /** 未指定速率时沿用默认 200/200，便于原有测试只关心条数与字节额度。 */
    public IngressBudget(int maxCount, Duration timeout, Limits control, Limits telemetry, Limits history) {
        this(maxCount, timeout, control, telemetry, history, 200, 200);
    }

    public IngressBudget(int maxCount, Duration timeout, Limits control, Limits telemetry, Limits history, int qos0Rate, int qos0Burst) {
        if (maxCount <= 0 || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("window and timeout must be positive");
        }
        if (qos0Rate <= 0 || qos0Burst <= 0) {
            throw new IllegalArgumentException("QoS 0 rate and burst must be positive");
        }
        this.maxCount = maxCount;
        timeoutNanos = timeout.toNanos();
        this.qos0Rate = qos0Rate;
        this.qos0Burst = qos0Burst;
        lanes.put(IngressPriority.CONTROL, new Lane(control));
        lanes.put(IngressPriority.TELEMETRY, new Lane(telemetry));
        lanes.put(IngressPriority.HISTORY, new Lane(history));
    }

    public long droppedQos0() { return dropped.sum(); }
    public int inFlight(IngressPriority priority) { return lanes.get(priority).used.get().count; }
    public int inFlightBytes(IngressPriority priority) { return lanes.get(priority).used.get().bytes; }
    void dropQos0() { dropped.increment(); }
    long timeoutNanos() { return timeoutNanos; }
    Window window() { return new Window(); }

    /** Window 和 Permit 只由所属 EventLoop 申请、检查和归还。 */
    final class Window {
        private final int[] counts = new int[lanes.size()];
        private final int[] sizes = new int[lanes.size()];
        private int total;

        Permit tryAcquire(IngressPriority priority, int bytes) {
            Lane lane = lanes.get(priority);
            int i = priority.ordinal();
            if (bytes < 0 || total >= maxCount || counts[i] >= lane.limits.localCount
                || bytes > lane.limits.localBytes - sizes[i] || !lane.take(bytes)) return null;
            counts[i]++;
            sizes[i] += bytes;
            total++;
            return new Permit(i, lane, bytes);
        }

        /** 本连接的窗口是否达到 percent%。 */
        boolean localAtLeast(IngressPriority priority, int percent) {
            int i = priority.ordinal();
            Lane lane = lanes.get(priority);
            return total * 100L >= (long) maxCount * percent
                || counts[i] * 100L >= (long) lane.limits.localCount * percent
                || sizes[i] * 100L >= (long) lane.limits.localBytes * percent;
        }

        /** 本级在节点上（全部连接合计）的额度是否达到 percent%。 */
        boolean nodeAtLeast(IngressPriority priority, int percent) {
            Lane lane = lanes.get(priority);
            Usage node = lane.used.get();
            return node.count * 100L >= (long) lane.limits.nodeCount * percent
                || node.bytes * 100L >= (long) lane.limits.nodeBytes * percent;
        }

        /** 单连接 QoS 0 token-bucket 速率限制。返回 true 时消耗 1 个 token，返回 false 时丢弃本条。 */
        boolean tryAcquireQoS0() {
            long now = System.nanoTime();
            long elapsed = now - qos0LastRefill;
            double added = (double) elapsed * qos0Rate / 1_000_000_000L;
            qos0Tokens = Math.min(qos0Burst, qos0Tokens + added);
            qos0LastRefill = now;
            if (qos0Tokens >= 1.0) {
                qos0Tokens -= 1.0;
                return true;
            }
            return false;
        }

        private double qos0Tokens = qos0Burst;
        private long qos0LastRefill = System.nanoTime();

        final class Permit implements AutoCloseable {
            private final int i;
            private final Lane lane;
            private final int bytes;
            private boolean released;

            Permit(int i, Lane lane, int bytes) {
                this.i = i;
                this.lane = lane;
                this.bytes = bytes;
            }

            @Override
            public void close() {
                if (released) return;
                released = true;
                counts[i]--;
                sizes[i] -= bytes;
                total--;
                lane.used.updateAndGet(old -> new Usage(old.count - 1, old.bytes - bytes));
            }
        }
    }
}
