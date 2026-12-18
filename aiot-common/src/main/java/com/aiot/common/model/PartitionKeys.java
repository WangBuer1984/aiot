// aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java
package com.aiot.common.model;

public final class PartitionKeys {

    private PartitionKeys() {}

    /** 上行与会话事件使用相同的认证身份作键，不承诺跨 Topic 有序。 */
    public static String of(String scope, String endpointId) {
        return scope + ":" + endpointId;
    }
}
