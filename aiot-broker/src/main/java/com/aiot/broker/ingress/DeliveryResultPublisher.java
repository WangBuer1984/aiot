// aiot-broker/src/main/java/com/aiot/broker/ingress/DeliveryResultPublisher.java
package com.aiot.broker.ingress;

import com.aiot.contract.v1.DeliveryResult;

import java.util.concurrent.CompletableFuture;

/** 下行投递结果写入 control Topic；失败只回报错误，由会话记录，不在 Broker 内重试。 */
public interface DeliveryResultPublisher {

    CompletableFuture<Void> publish(DeliveryResult result);
}
