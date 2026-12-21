// aiot-broker/src/main/java/com/aiot/broker/cluster/DrainController.java
package com.aiot.broker.cluster;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** 停机时按固定速率分批断开存量连接，避免同时踢线造成重连洪峰。 */
public final class DrainController {

    private final ScheduledExecutorService scheduler;

    public DrainController(ScheduledExecutorService scheduler) {
        this.scheduler = scheduler;
    }

    /** 返回超时前未执行的断开动作数量。 */
    public int drain(List<Runnable> work, int ratePerSecond, Duration timeout) {
        if (work.isEmpty()) return 0;
        long intervalMs = Math.max(1L, 1_000L / Math.max(1, ratePerSecond));
        AtomicInteger index = new AtomicInteger();
        ScheduledFuture<?> task = scheduler.scheduleAtFixedRate(() -> {
            int current = index.getAndIncrement();
            if (current < work.size()) {
                work.get(current).run();
            }
        }, 0, intervalMs, TimeUnit.MILLISECONDS);
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            while (index.get() < work.size() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            task.cancel(false);
        }
        return work.size() - Math.min(index.get(), work.size());
    }
}
