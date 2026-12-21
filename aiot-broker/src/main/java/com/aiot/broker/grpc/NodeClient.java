// aiot-broker/src/main/java/com/aiot/broker/grpc/NodeClient.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.Owner;

import java.util.concurrent.CompletionStage;

/** 跨节点强制断连的客户端抽象；生产实现走 gRPC，测试用内存替身。 */
public interface NodeClient {

    CompletionStage<Boolean> forceDisconnect(
        String nodeId,
        String scope,
        String endpointId,
        Owner owner,
        String reason
    );
}
