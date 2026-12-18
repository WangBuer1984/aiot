// aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java
package com.aiot.common.auth;

public final class InvalidTokenException extends Exception {

    public enum Reason { MALFORMED, UNSUPPORTED_ALGORITHM, UNKNOWN_KEY, BAD_SIGNATURE, EXPIRED, MISSING_CLAIM }

    private final Reason reason;

    public InvalidTokenException(Reason reason) {
        super(reason.name(), null, false, false);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
