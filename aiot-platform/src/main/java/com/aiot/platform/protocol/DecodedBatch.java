// aiot-platform/src/main/java/com/aiot/platform/protocol/DecodedBatch.java
package com.aiot.platform.protocol;

import java.time.Instant;

/** 紧凑解码批次：基本类型数组，不为每个采样点创建对象。 */
public record DecodedBatch(
    String productId,
    String revision,
    String[] signalNames,
    double[] values,
    boolean[] valid,
    Instant[] deviceTimes,
    int count
) {
    public int size() {
        return count;
    }
}