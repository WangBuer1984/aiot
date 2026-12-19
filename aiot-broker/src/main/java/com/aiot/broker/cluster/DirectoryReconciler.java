// aiot-broker/src/main/java/com/aiot/broker/cluster/DirectoryReconciler.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionContext;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

/**
 * Redis 故障切换后的目录核对：只读目录、比对本地会话归属，不覆盖目录。
 * 归属不符或目录缺失时通知调用方断开本地会话，由终端重新建连。
 */
public final class DirectoryReconciler {

    public enum Outcome { MATCH, MISMATCH, MISSING }

    private final SessionDirectory directory;
    private final BiConsumer<SessionContext, Outcome> disconnect;

    public DirectoryReconciler(SessionDirectory directory, BiConsumer<SessionContext, Outcome> disconnect) {
        this.directory = directory;
        this.disconnect = disconnect;
    }

    public CompletionStage<Void> reconcile(List<SessionContext> sessions) {
        if (sessions.isEmpty()) return CompletableFuture.completedFuture(null);
        var stages = sessions.stream()
            .map(session -> directory.lookup(session.sessionKey()).thenAccept(owner -> {
                Outcome outcome;
                if (owner.isEmpty()) {
                    outcome = Outcome.MISSING;
                } else {
                    boolean matches = owner.get().connectionId().equals(session.connectionId())
                        && owner.get().epoch() == session.epoch();
                    outcome = matches ? Outcome.MATCH : Outcome.MISMATCH;
                }
                if (outcome != Outcome.MATCH) {
                    disconnect.accept(session, outcome);
                }
            }))
            .map(CompletionStage::toCompletableFuture)
            .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(stages);
    }
}
