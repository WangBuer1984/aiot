// aiot-broker/src/main/java/com/aiot/broker/cluster/ReadinessHealthIndicator.java
package com.aiot.broker.cluster;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

/** 就绪探针：四个自保护维度任一超限即 DOWN；运行时尚未启动时也返回 DOWN。 */
@Component("brokerReadinessHealthIndicator")
public class ReadinessHealthIndicator implements HealthIndicator {

    private final BrokerRuntimeHolder runtime;
    private final SelfProtection direct;

    @Autowired
    public ReadinessHealthIndicator(com.aiot.broker.BrokerRuntime runtime) {
        this.runtime = () -> runtime;
        this.direct = null;
    }

    ReadinessHealthIndicator(SelfProtection protection) {
        this.runtime = null;
        this.direct = protection;
    }

    @Override
    public Health health() {
        SelfProtection protection = runtime != null ? runtime.get().selfProtection() : direct;
        if (protection == null) {
            return Health.down().withDetail("reason", "broker-not-started").build();
        }
        Health.Builder builder = protection.isReady() ? Health.up() : Health.down();
        return builder
            .withDetail("connections", protection.connections())
            .withDetail("connectsInWindow", protection.connectsInWindow())
            .withDetail("kafkaInFlight", protection.kafkaInFlight())
            .withDetail("offHeapBytes", protection.offHeapBytes())
            .build();
    }

    private interface BrokerRuntimeHolder {
        com.aiot.broker.BrokerRuntime get();
    }
}
