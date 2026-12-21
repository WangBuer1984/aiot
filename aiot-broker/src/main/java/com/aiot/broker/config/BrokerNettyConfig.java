// aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java
package com.aiot.broker.config;

public record BrokerNettyConfig(
    String host,
    int port,
    int bossThreads,
    int workerThreads,
    int soBacklog,
    int soRcvBufBytes,
    int soSndBufBytes,
    int minRecvBufBytes,
    int initialRecvBufBytes,
    int maxRecvBufBytes,
    int maxMqttFrameBytes,
    int writeBufferLowWaterMark,
    int writeBufferHighWaterMark,
    int minKeepAliveSeconds,
    int maxKeepAliveSeconds,
    int handshakeTimeoutSeconds
) {
    /** workerThreads 为 0 时由 Netty 按 CPU 核数决定。port 为 0 时由系统分配，仅用于测试。 */
    public static BrokerNettyConfig defaults(String host, int port) {
        return new BrokerNettyConfig(
            host,
            port,
            1,
            0,
            4096,
            32 * 1024,
            32 * 1024,
            256,
            2048,
            64 * 1024,
            128 * 1024,
            32 * 1024,
            64 * 1024,
            30,
            300,
            10
        );
    }

    public BrokerNettyConfig withLimits(int maxMqttFrameBytes, int minKeepAliveSeconds, int maxKeepAliveSeconds) {
        return new BrokerNettyConfig(
            host, port, bossThreads, workerThreads, soBacklog, soRcvBufBytes, soSndBufBytes,
            minRecvBufBytes, initialRecvBufBytes, maxRecvBufBytes, maxMqttFrameBytes,
            writeBufferLowWaterMark, writeBufferHighWaterMark, minKeepAliveSeconds, maxKeepAliveSeconds,
            handshakeTimeoutSeconds
        );
    }
}
