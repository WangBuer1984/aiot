// aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/DeviceRecord.java
package com.aiot.bootstrap.domain;

/** 设备档案：只保留换票需要的字段，不包含证书。 */
public record DeviceRecord(
    String endpointId,
    String productId,
    String productRevision,
    String scope,
    boolean enabled
) {}