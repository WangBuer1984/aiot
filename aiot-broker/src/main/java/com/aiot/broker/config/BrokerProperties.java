// aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java
package com.aiot.broker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("aiot.broker")
public record BrokerProperties(
    @DefaultValue("") String nodeId,
    @DefaultValue("0.0.0.0") String mqttHost,
    @DefaultValue("8883") int mqttPort,
    @DefaultValue("true") boolean tlsEnabled,
    @DefaultValue("") String tlsCertificate,
    @DefaultValue("") String tlsPrivateKey,
    @DefaultValue("redis://127.0.0.1:6379") String redisUri,
    @DefaultValue("2s") Duration redisTimeout,
    @DefaultValue("127.0.0.1:9092") String kafkaBootstrapServers,
    @DefaultValue("20000") int kafkaMaxInFlight,
    @DefaultValue("131072") int maxMqttFrameBytes,
    @DefaultValue("30") int minKeepAliveSeconds,
    @DefaultValue("300") int maxKeepAliveSeconds,
    @DefaultValue("64") int maxInFlightPerSession,
    @DefaultValue("200") int qos0Rate,
    @DefaultValue("200") int qos0Burst,
    @DefaultValue("5s") Duration heartbeatInterval,
    @DefaultValue("15s") Duration heartbeatTtl,
    @DefaultValue("2s") Duration syncInterval,
    @DefaultValue("9090") int grpcPort,
    @DefaultValue("") String advertisedGrpcAddress,
    @DefaultValue("50000") int maxConnections,
    @DefaultValue("1000") int maxConnectRatePerSecond,
    @DefaultValue("1073741824") long maxOffHeapBytes,
    @DefaultValue("200") int drainRatePerSecond,
    @DefaultValue("512") int reconcileBatchSize,
    @DefaultValue("250ms") Duration reconcileInterval
) {}
