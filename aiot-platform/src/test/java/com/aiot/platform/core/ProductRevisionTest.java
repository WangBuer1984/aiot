// aiot-platform/src/test/java/com/aiot/platform/core/ProductRevisionTest.java
package com.aiot.platform.core;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest
class ProductRevisionTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired ProductRevisionMapper revisions;

    @Test
    void readsImmutableRevisionSnapshot() {
        revisions.insertProductForTest("tbox-m1", "T-Box M1");
        revisions.insertRevisionForTest("tbox-m1", "r3", "VENDOR_FRAME", "HEX_TEXT", 16384, "demo-hex");

        ProductRevision revision = revisions.find("tbox-m1", "r3").orElseThrow();
        assertEquals(ProductRevision.PayloadFormat.VENDOR_FRAME, revision.format());
        assertEquals(ProductRevision.WireEncoding.HEX_TEXT, revision.wireEncoding());
        assertEquals(16384, revision.frameMaxBytes());
        assertTrue(revisions.find("tbox-m1", "r9").isEmpty());
    }
}