// aiot-broker/src/main/java/com/aiot/broker/downlink/DownlinkDispatcher.java
package com.aiot.broker.downlink;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.session.SessionContext;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverDownlinkResponse;
import com.aiot.contract.v1.DeliverStatus;
import com.aiot.contract.v1.Owner;
import com.aiot.contract.v1.QueryDeliveryResponse;

import java.util.Arrays;
import java.util.Optional;

/**
 * 下行派发的归属校验与去重。Owner 四元组任一不符即 NOT_SENT；
 * 同一 deliveryId 只向会话投递一次，重复请求返回首次结果。
 */
public final class DownlinkDispatcher {

    public interface SessionSink {
        Optional<SessionContext> find(SessionKey key);
        boolean deliver(SessionContext session, DeliverDownlinkRequest request);
    }

    private final NodeIdentity self;
    private final SessionSink sink;
    private final DeliveryResultCache cache;
    private final io.micrometer.core.instrument.MeterRegistry meterRegistry;

    public DownlinkDispatcher(NodeIdentity self, SessionSink sink, DeliveryResultCache cache) {
        this(self, sink, cache, io.micrometer.core.instrument.Metrics.globalRegistry);
    }

    public DownlinkDispatcher(
        NodeIdentity self, SessionSink sink, DeliveryResultCache cache,
        io.micrometer.core.instrument.MeterRegistry meterRegistry
    ) {
        this.self = self;
        this.sink = sink;
        this.cache = cache;
        this.meterRegistry = meterRegistry;
    }

    public synchronized DeliverDownlinkResponse deliver(DeliverDownlinkRequest request) {
        String deliveryId = request.getDeliveryId();
        Optional<DeliveryResultCache.Cached> cached = cache.get(deliveryId);
        if (cached.isPresent()) {
            return response(cached.get().status(), cached.get().reason());
        }
        SessionKey key = new SessionKey(request.getScope(), request.getEndpointId());
        Optional<SessionContext> found = sink.find(key);
        if (found.isEmpty() || !matches(request.getOwner(), found.get())) {
            return remember(deliveryId, DeliverStatus.NOT_SENT, "owner-mismatch");
        }
        boolean accepted = sink.deliver(found.get(), request);
        return remember(deliveryId, accepted ? DeliverStatus.ACCEPTED : DeliverStatus.NOT_SENT,
            accepted ? "" : "session-rejected");
    }

    public QueryDeliveryResponse query(String deliveryId) {
        return cache.get(deliveryId)
            .map(cached -> QueryDeliveryResponse.newBuilder().setStatus(cached.status()).setReason(cached.reason()).build())
            .orElseGet(() -> QueryDeliveryResponse.newBuilder()
                .setStatus(DeliverStatus.UNKNOWN).setReason("unknown-delivery").build());
    }

    private boolean matches(Owner owner, SessionContext session) {
        return owner != null
            && self.nodeId().equals(owner.getNodeId())
            && self.bootId().equals(owner.getBootId())
            && owner.getEpoch() == session.epoch()
            && Arrays.equals(owner.getConnectionId().toByteArray(), IdGenerator.toBytes(session.connectionId()));
    }

    private DeliverDownlinkResponse remember(String deliveryId, DeliverStatus status, String reason) {
        cache.put(deliveryId, status, reason);
        meterRegistry.counter("aiot.broker.downlink.results", "outcome", status.name()).increment();
        return response(status, reason);
    }

    private static DeliverDownlinkResponse response(DeliverStatus status, String reason) {
        return DeliverDownlinkResponse.newBuilder().setStatus(status).setReason(reason).build();
    }
}
