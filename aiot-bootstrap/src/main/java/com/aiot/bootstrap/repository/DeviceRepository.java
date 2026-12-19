// aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java
package com.aiot.bootstrap.repository;

import com.aiot.bootstrap.domain.DeviceRecord;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public class DeviceRepository {

    private final JdbcTemplate jdbc;

    public DeviceRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<DeviceRecord> find(String endpointId) {
        List<DeviceRecord> rows = jdbc.query(
            "SELECT endpoint_id, product_id, product_revision, scope, enabled FROM device WHERE endpoint_id = ?",
            new DataClassRowMapper<>(DeviceRecord.class), endpointId);
        return rows.stream().findFirst();
    }
}