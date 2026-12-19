// aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository/DeviceRepositoryTest.java
package com.aiot.bootstrap.repository;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.bootstrap.mapper.DeviceMapper;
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
class DeviceRepositoryTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired DeviceRepository devices;
    @Autowired DeviceMapper mapper;

    @Test
    void findsEnabledAndDisabledDevicesThroughMapper() {
        mapper.insertForTest("tbox-017", "p1", "r1", "prod", true);
        mapper.insertForTest("tbox-018", "p1", "r1", "prod", false);

        DeviceRecord enabled = devices.find("tbox-017").orElseThrow();
        assertTrue(enabled.enabled());
        assertEquals("p1", enabled.productId());
        assertEquals("r1", enabled.productRevision());

        assertFalse(devices.find("tbox-018").orElseThrow().enabled());
        assertTrue(devices.find("missing").isEmpty());
    }
}