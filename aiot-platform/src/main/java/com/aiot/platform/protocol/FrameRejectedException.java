// aiot-platform/src/main/java/com/aiot/platform/protocol/FrameRejectedException.java
package com.aiot.platform.protocol;

/** 帧被护栏或解码器拒绝；调用方应写入死信并附原因。 */
public final class FrameRejectedException extends RuntimeException {

    public FrameRejectedException(String message) {
        super(message);
    }

    public FrameRejectedException(String message, Throwable cause) {
        super(message, cause);
    }
}