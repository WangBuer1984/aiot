// aiot-broker/src/main/java/com/aiot/broker/cluster/DirectoryReconciler.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionContext;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * Redis 故障切换后的目录核对：只读目录、比对本地会话归属，不覆盖目录。
 * 归属不符或目录缺失时通知调用方断开本地会话，由终端重新建连。
 */
public final class DirectoryReconciler {

    private final SessionDirectory directory;
    private final Consumer<SessionContext> disconnect;

    public DirectoryReconciler(SessionDirectory directory, Consumer<SessionContext> disconnect) {
        this.directory = directory;
        this.disconnect = disconnect;
    }

    public CompletionStage<Void> reconcile(List<SessionContext> sessions) {
        if (sessions.isEmpty()) return CompletableFuture.completedFuture(null);
        var stages = sessions.stream()
            .map(session -> directory.lookup(session.sessionKey()).thenAccept(owner -> {
                boolean matches = owner.isPresent()
                    && owner.get().connectionId().equals(session.connectionId())
                    && owner.get().epoch() == session.epoch();
                if (!matches) {
                    disconnect.accept(session);
                }
            }))
            .map(CompletionStage::toCompletableFuture)
            .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(stages);
    }
}
