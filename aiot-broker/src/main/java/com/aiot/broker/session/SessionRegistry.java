// aiot-broker/src/main/java/com/aiot/broker/session/SessionRegistry.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;
import org.apache.pekko.actor.typed.ActorRef;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/** 连接内会话的只读注册表，供 gRPC 派发线程与目录核对使用；写入只由 SessionSupervisor 完成。 */
public final class SessionRegistry {

    public record Entry(
        SessionContext session,
        ActorRef<SessionActor.Command> ref,
        SessionActor.OutboundFrameSink sink
    ) {}

    private final Map<SessionKey, Entry> sessions = new ConcurrentHashMap<>();

    public Optional<Entry> find(SessionKey key) {
        return Optional.ofNullable(sessions.get(key));
    }

    public void put(SessionKey key, Entry entry) {
        sessions.put(key, entry);
    }

    public boolean remove(SessionKey key, ActorRef<SessionActor.Command> ref) {
        Entry current = sessions.get(key);
        if (current != null && current.ref().equals(ref)) {
            return sessions.remove(key, current);
        }
        return false;
    }

    public List<SessionContext> contexts() {
        return sessions.values().stream().map(Entry::session).toList();
    }

    public void forEach(Consumer<Entry> consumer) {
        sessions.values().forEach(consumer);
    }

    public int size() {
        return sessions.size();
    }
}
