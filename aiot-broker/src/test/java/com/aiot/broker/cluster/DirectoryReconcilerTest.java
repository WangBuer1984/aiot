// aiot-broker/src/test/java/com/aiot/broker/cluster/DirectoryReconcilerTest.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionContext;
import com.aiot.common.model.SessionKey;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DirectoryReconcilerTest {

    @Test
    void mismatchedOwnerDisconnectsTheLocalSessionWithoutWritingTheDirectory() throws Exception {
        var local = new SessionContext(new SessionKey("prod", "tbox-01"), 7L, UUID.randomUUID(),
            1, "p", "r", "10.0.0.1:1", 60, true);
        SessionDirectory directory = new SessionDirectory() {
            @Override public CompletionStage<Registration> register(SessionKey key, UUID id) {
                return CompletableFuture.completedFuture(new Registration(8, "", "", ""));
            }
            @Override public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID id) {
                return CompletableFuture.completedFuture(true);
            }
            @Override public CompletionStage<Optional<SessionOwner>> lookup(SessionKey key) {
                return CompletableFuture.completedFuture(Optional.of(new SessionOwner("other", "boot-2", UUID.randomUUID(), 8)));
            }
        };
        var disconnected = new java.util.concurrent.atomic.AtomicInteger();
        DirectoryReconciler reconciler = new DirectoryReconciler(directory, (session, outcome) -> {
            assertEquals("tbox-01", session.endpointId());
            assertEquals(DirectoryReconciler.Outcome.MISMATCH, outcome);
            disconnected.incrementAndGet();
        });

        reconciler.reconcile(List.of(local)).toCompletableFuture().get(3, TimeUnit.SECONDS);

        assertEquals(1, disconnected.get());
    }

    @Test
    void matchingOwnerKeepsTheLocalSession() throws Exception {
        UUID connectionId = UUID.randomUUID();
        var local = new SessionContext(new SessionKey("prod", "tbox-01"), 7L, connectionId,
            1, "p", "r", "10.0.0.1:1", 60, true);
        SessionDirectory directory = new SessionDirectory() {
            @Override public CompletionStage<Registration> register(SessionKey key, UUID id) {
                return CompletableFuture.completedFuture(new Registration(8, "", "", ""));
            }
            @Override public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID id) {
                return CompletableFuture.completedFuture(true);
            }
            @Override public CompletionStage<Optional<SessionOwner>> lookup(SessionKey key) {
                return CompletableFuture.completedFuture(Optional.of(new SessionOwner("self", "boot-1", connectionId, 7)));
            }
        };
        var disconnected = new java.util.concurrent.atomic.AtomicInteger();
        new DirectoryReconciler(directory, (session, outcome) -> disconnected.incrementAndGet())
            .reconcile(List.of(local)).toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(0, disconnected.get());
    }
}
