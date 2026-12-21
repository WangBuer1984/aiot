// aiot-broker/src/main/java/com/aiot/broker/grpc/GrpcNodeClient.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.BrokerDownlinkGrpc;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.Owner;
import io.grpc.Channel;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

/** 按节点地址建立 gRPC 通道并调用 ForceDisconnect；地址解析由调用方提供。 */
public final class GrpcNodeClient implements NodeClient {

    private final java.util.function.Function<String, Channel> channelProvider;
    private final Map<String, Channel> channels = new ConcurrentHashMap<>();

    public GrpcNodeClient(java.util.function.Function<String, Channel> channelProvider) {
        this.channelProvider = channelProvider;
    }

    @Override
    public CompletionStage<Boolean> forceDisconnect(
        String nodeId, String scope, String endpointId, Owner owner, String reason
    ) {
        Channel channel = channels.get(nodeId);
        if (channel == null) {
            channel = channelProvider.apply(nodeId);
            if (channel == null) {
                return CompletableFuture.completedFuture(false);
            }
            channels.put(nodeId, channel);
        }
        ForceDisconnectRequest request = ForceDisconnectRequest.newBuilder()
            .setScope(scope).setEndpointId(endpointId).setOwner(owner).setReason(reason).build();
        var stub = BrokerDownlinkGrpc.newFutureStub(channel);
        var listenable = stub.forceDisconnect(request);
        CompletableFuture<ForceDisconnectResponse> response = new CompletableFuture<>();
        listenable.addListener(() -> {
            try {
                response.complete(listenable.get());
            } catch (Exception e) {
                response.completeExceptionally(e);
            }
        }, Runnable::run);
        return response
            .thenApply(ForceDisconnectResponse::getDisconnected)
            .exceptionally(error -> false);
    }

    public void close() {
        channels.values().forEach(channel -> {
            if (channel instanceof io.grpc.ManagedChannel managed) {
                managed.shutdownNow();
            }
        });
        channels.clear();
    }
}
