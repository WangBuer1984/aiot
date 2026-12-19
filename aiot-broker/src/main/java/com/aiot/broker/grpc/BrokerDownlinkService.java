// aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerDownlinkService.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.BrokerDownlinkGrpc;
import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverDownlinkResponse;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.QueryDeliveryRequest;
import com.aiot.contract.v1.QueryDeliveryResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** gRPC 适配层：异常统一映射为 UNKNOWN/NOT_FOUND，不把堆栈泄露给调用方。 */
public final class BrokerDownlinkService extends BrokerDownlinkGrpc.BrokerDownlinkImplBase {

    private static final Logger log = LoggerFactory.getLogger(BrokerDownlinkService.class);

    private final DownlinkService delegate;

    public BrokerDownlinkService(DownlinkService delegate) {
        this.delegate = delegate;
    }

    @Override
    public void deliverDownlink(DeliverDownlinkRequest request, StreamObserver<DeliverDownlinkResponse> response) {
        try {
            response.onNext(delegate.deliver(request));
            response.onCompleted();
        } catch (RuntimeException e) {
            log.warn("DeliverDownlink failed for {}: {}", request.getDeliveryId(), e.toString());
            response.onError(Status.UNKNOWN.withDescription("deliver failed").asRuntimeException());
        }
    }

    @Override
    public void queryDelivery(QueryDeliveryRequest request, StreamObserver<QueryDeliveryResponse> response) {
        try {
            response.onNext(delegate.query(request));
            response.onCompleted();
        } catch (RuntimeException e) {
            log.warn("QueryDelivery failed for {}: {}", request.getDeliveryId(), e.toString());
            response.onError(Status.UNKNOWN.withDescription("query failed").asRuntimeException());
        }
    }

    @Override
    public void forceDisconnect(ForceDisconnectRequest request, StreamObserver<ForceDisconnectResponse> response) {
        try {
            response.onNext(delegate.forceDisconnect(request));
            response.onCompleted();
        } catch (RuntimeException e) {
            log.warn("ForceDisconnect failed for {}: {}", request.getEndpointId(), e.toString());
            response.onError(Status.UNKNOWN.withDescription("force disconnect failed").asRuntimeException());
        }
    }
}
