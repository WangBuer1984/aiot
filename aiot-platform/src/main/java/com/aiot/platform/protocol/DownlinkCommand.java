// aiot-platform/src/main/java/com/aiot/platform/protocol/DownlinkCommand.java
package com.aiot.platform.protocol;

import java.time.Instant;

/** 平台到终端的下行指令；计划 4 只用它声明插件接口，编码在计划 5 使用。 */
public record DownlinkCommand(String messageId, String action, byte[] params, Instant expiresAt) {}