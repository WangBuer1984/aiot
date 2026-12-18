// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java
package com.aiot.broker.cluster;

public interface RevocationCheck {

    boolean isRevoked(String endpointId, String jti);
}
