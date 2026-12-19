// aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerGrpcServer.java
package com.aiot.broker.grpc;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/** 平台到 Broker 的 gRPC 服务生命周期。生产用 Netty 端口，测试用 in-process 名字。 */
public final class BrokerGrpcServer {

    private final Server server;

    public BrokerGrpcServer(DownlinkService service, int port) {
        this(service, ServerBuilder.forPort(port));
    }

    BrokerGrpcServer(DownlinkService service, ServerBuilder<?> builder) {
        this.server = builder.addService(new BrokerDownlinkService(service)).build();
    }

    public void start() throws IOException {
        server.start();
    }

    public void close() {
        server.shutdownNow();
        try {
            if (!server.awaitTermination(3, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            server.shutdownNow();
        }
    }
}
