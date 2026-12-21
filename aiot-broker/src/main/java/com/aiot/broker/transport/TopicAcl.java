// aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java
package com.aiot.broker.transport;

import com.aiot.common.auth.DeviceClaims;

/**
 * 终端只能在自己的命名空间内发布和订阅：上行 aiot/v1/{scope}/{endpointId}/up/...，
 * 下行 aiot/v1/{scope}/{endpointId}/down/...。scope 与 endpointId 取自 JWT。
 * 前缀本身不含通配符，因此前缀之后无论出现什么通配符，匹配空间都落在本终端之内。
 */
public final class TopicAcl {

    private final String upPrefix;
    private final String downPrefix;

    public TopicAcl(DeviceClaims claims) {
        String root = "aiot/v1/" + claims.scope() + "/" + claims.endpointId();
        this.upPrefix = root + "/up/";
        this.downPrefix = root + "/down/";
    }

    public boolean canPublish(String topic) {
        return topic != null
            && topic.length() > upPrefix.length()
            && topic.startsWith(upPrefix)
            && topic.indexOf('#') < 0
            && topic.indexOf('+') < 0;
    }

    public boolean canSubscribe(String topicFilter) {
        return topicFilter != null
            && topicFilter.length() > downPrefix.length()
            && topicFilter.startsWith(downPrefix);
    }
}
