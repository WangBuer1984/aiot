// aiot-broker/src/test/java/com/aiot/broker/grpc/BrokerGrpcServerTest.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.*;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class BrokerGrpcServerTest {

    @Test
    void servesDeliverQueryAndForceDisconnect() throws Exception {
        DownlinkService service = new DownlinkService() {
            @Override public DeliverDownlinkResponse deliver(DeliverDownlinkRequest request) {
                return DeliverDownlinkResponse.newBuilder()
                    .setStatus(DeliverStatus.NOT_SENT).setReason("no-session").build();
            }
            @Override public QueryDeliveryResponse query(QueryDeliveryRequest request) {
                return QueryDeliveryResponse.newBuilder().setStatus(DeliverStatus.UNKNOWN).build();
            }
            @Override public ForceDisconnectResponse forceDisconnect(ForceDisconnectRequest request) {
                return ForceDisconnectResponse.newBuilder().setDisconnected(false).build();
            }
        };
        String name = InProcessServerBuilder.generateName();
        BrokerGrpcServer server = new BrokerGrpcServer(service, InProcessServerBuilder.forName(name));
        server.start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        var stub = BrokerDownlinkGrpc.newBlockingStub(channel);
        try {
            assertEquals(DeliverStatus.NOT_SENT, stub.deliverDownlink(DeliverDownlinkRequest.getDefaultInstance()).getStatus());
            assertEquals(DeliverStatus.UNKNOWN, stub.queryDelivery(QueryDeliveryRequest.getDefaultInstance()).getStatus());
            assertFalse(stub.forceDisconnect(ForceDisconnectRequest.getDefaultInstance()).getDisconnected());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.close();
        }
    }
}
