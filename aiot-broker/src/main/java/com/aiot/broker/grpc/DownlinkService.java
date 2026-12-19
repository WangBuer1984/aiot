// aiot-broker/src/main/java/com/aiot/broker/grpc/DownlinkService.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverDownlinkResponse;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.QueryDeliveryRequest;
import com.aiot.contract.v1.QueryDeliveryResponse;

/** Broker 下行控制面的业务接口，gRPC 服务只负责协议编解码。 */
public interface DownlinkService {

    DeliverDownlinkResponse deliver(DeliverDownlinkRequest request);

    QueryDeliveryResponse query(QueryDeliveryRequest request);

    ForceDisconnectResponse forceDisconnect(ForceDisconnectRequest request);
}
