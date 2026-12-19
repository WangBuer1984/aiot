// aiot-platform/src/main/java/com/aiot/platform/protocol/ProtocolPlugin.java
package com.aiot.platform.protocol;

import com.aiot.platform.core.ProductRevision;

import java.util.Optional;

/** 协议插件：把一种终端载荷格式转换成标准信号，或反向编码下行指令。 */
public interface ProtocolPlugin {

    String id();

    DecodedBatch decode(byte[] payload, ProductRevision revision);

    byte[] encode(DownlinkCommand command, ProductRevision revision);

    Optional<String> extractCorrelation(byte[] payload, ProductRevision revision);
}