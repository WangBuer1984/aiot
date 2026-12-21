// aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java
package com.aiot.broker.transport;

import com.aiot.common.auth.DeviceClaims;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicAclTest {

    private final TopicAcl acl = new TopicAcl(
        new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", Instant.MAX)
    );

    @Test
    void allowsPublishOnlyUnderOwnUpNamespace() {
        assertTrue(acl.canPublish("aiot/v1/prod/tbox-017/up/telemetry"));
        assertTrue(acl.canPublish("aiot/v1/prod/tbox-017/up/reply/readFirmwareVersion"));

        assertFalse(acl.canPublish("aiot/v1/prod/tbox-018/up/telemetry"), "another endpoint");
        assertFalse(acl.canPublish("aiot/v1/test/tbox-017/up/telemetry"), "another scope");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-0170/up/telemetry"), "prefix of a longer endpoint id");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/down/reply"), "downlink namespace");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/up/"), "empty type");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/up/+"), "wildcards are not valid in a topic name");
        assertFalse(acl.canPublish(null));
    }

    @Test
    void allowsSubscribeOnlyToFiltersConfinedToOwnDownNamespace() {
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/#"));
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/+/req"));
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/time"));

        assertFalse(acl.canSubscribe("#"));
        assertFalse(acl.canSubscribe("aiot/v1/prod/+/down/#"), "wildcard in place of the endpoint id");
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-017/#"), "would also match the up namespace");
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-018/down/#"));
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-017/up/#"));
    }
}
