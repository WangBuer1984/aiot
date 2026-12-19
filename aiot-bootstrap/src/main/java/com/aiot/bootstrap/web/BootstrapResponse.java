// aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapResponse.java
package com.aiot.bootstrap.web;

import java.util.List;

/** 换票响应：入口域名、短期 JWT、缓存与重连参数。 */
public record BootstrapResponse(
    List<String> lbHosts,
    String jwt,
    long ttlSeconds,
    int keepAliveSeconds,
    long retryAfterMs,
    long jitterMs
) {}