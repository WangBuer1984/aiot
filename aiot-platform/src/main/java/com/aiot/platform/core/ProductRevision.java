// aiot-platform/src/main/java/com/aiot/platform/core/ProductRevision.java
package com.aiot.platform.core;

/** 不可变的产品修订快照：协议格式、线路编码、帧长上限、插件与矩阵。 */
public record ProductRevision(
    String productId,
    String revision,
    PayloadFormat format,
    WireEncoding wireEncoding,
    int frameMaxBytes,
    String pluginId,
    String matrixJson,
    String mappingJson
) {
    /** MyBatis 构造器映射传入的是 Integer，这里显式收窄。 */
    public ProductRevision(
        String productId, String revision, PayloadFormat format, WireEncoding wireEncoding,
        Integer frameMaxBytes, String pluginId, String matrixJson, String mappingJson
    ) {
        this(productId, revision, format, wireEncoding,
            frameMaxBytes == null ? 0 : frameMaxBytes, pluginId, matrixJson, mappingJson);
    }

    public enum PayloadFormat { VENDOR_FRAME, PROTOBUF }

    public enum WireEncoding { RAW_BYTES, HEX_TEXT }
}