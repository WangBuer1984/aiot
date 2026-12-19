// aiot-broker/src/test/java/com/aiot/broker/cluster/DrainControllerTest.java
package com.aiot.broker.cluster;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class DrainControllerTest {

    @Test
    void drainsInBatchesAtTheConfiguredRate() throws Exception {
        AtomicInteger executed = new AtomicInteger();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try {
            DrainController controller = new DrainController(scheduler);
            List<Runnable> work = java.util.stream.IntStream.range(0, 5)
                .mapToObj(i -> (Runnable) executed::incrementAndGet).toList();
            int remaining = controller.drain(work, 2, Duration.ofSeconds(5));
            assertEquals(0, remaining);
            assertEquals(5, executed.get());
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void returnsRemainingWorkWhenTheDeadlinePasses() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try {
            DrainController controller = new DrainController(scheduler);
            List<Runnable> work = java.util.stream.IntStream.range(0, 3)
                .mapToObj(i -> (Runnable) () -> {}).toList();
            int remaining = controller.drain(work, 1, Duration.ofMillis(10));
            assertTrue(remaining > 0);
        } finally {
            scheduler.shutdownNow();
        }
    }
}
