// aiot-broker/src/test/java/com/aiot/broker/grpc/NodeClientTest.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.BrokerDownlinkGrpc;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.Owner;
import com.google.protobuf.ByteString;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class NodeClientTest {

    @Test
    void sendsForceDisconnectWithTheFullOwner() throws Exception {
        String name = InProcessServerBuilder.generateName();
        var received = new CompletableFuture<ForceDisconnectRequest>();
        var server = InProcessServerBuilder.forName(name).addService(new BrokerDownlinkGrpc.BrokerDownlinkImplBase() {
            @Override public void forceDisconnect(ForceDisconnectRequest request, StreamObserver<ForceDisconnectResponse> response) {
                received.complete(request);
                response.onNext(ForceDisconnectResponse.newBuilder().setDisconnected(true).build());
                response.onCompleted();
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            NodeClient client = new GrpcNodeClient(id -> channel);
            Owner owner = Owner.newBuilder().setNodeId("a").setBootId("b")
                .setConnectionId(ByteString.copyFrom(new byte[16])).setEpoch(7).build();
            assertTrue(client.forceDisconnect("node-a", "prod", "tbox-01", owner, "SUPERSEDED")
                .toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals("tbox-01", received.get(3, TimeUnit.SECONDS).getEndpointId());
            assertEquals(7, received.get().getOwner().getEpoch());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void ownerMismatchReturnsFalseAndDoesNotDisconnect() throws Exception {
        String name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).addService(new BrokerDownlinkGrpc.BrokerDownlinkImplBase() {
            @Override public void forceDisconnect(ForceDisconnectRequest request, StreamObserver<ForceDisconnectResponse> response) {
                response.onNext(ForceDisconnectResponse.newBuilder().setDisconnected(false).build());
                response.onCompleted();
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            NodeClient client = new GrpcNodeClient(id -> channel);
            Owner owner = Owner.newBuilder().setNodeId("a").setBootId("b")
                .setConnectionId(ByteString.copyFrom(new byte[16])).setEpoch(7).build();
            assertFalse(client.forceDisconnect("node-a", "prod", "tbox-01", owner, "SUPERSEDED")
                .toCompletableFuture().get(3, TimeUnit.SECONDS));
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }
}
