// aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapException.java
package com.aiot.bootstrap.service;

/** 换票失败原因；控制器按原因映射 HTTP 状态。 */
public final class BootstrapException extends RuntimeException {

    public enum Reason {
        INVALID_ENDPOINT_IDENTITY,
        DEVICE_NOT_FOUND,
        DEVICE_DISABLED,
        DATABASE_UNAVAILABLE
    }

    private final Reason reason;

    public BootstrapException(Reason reason) {
        super(reason.name(), null, false, false);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}