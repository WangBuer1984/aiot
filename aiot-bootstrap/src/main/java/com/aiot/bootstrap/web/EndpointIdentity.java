// aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/EndpointIdentity.java
package com.aiot.bootstrap.web;

/** LB 校验客户端证书后注入的终端身份。 */
public record EndpointIdentity(String endpointId, String certificateSerial) {}