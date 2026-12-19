// aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java
package com.aiot.bootstrap.repository;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.bootstrap.mapper.DeviceMapper;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/** 兼容层：实际查询由 MyBatis-Plus XML mapper 完成。 */
@Repository
public class DeviceRepository {

    private final DeviceMapper mapper;

    public DeviceRepository(DeviceMapper mapper) {
        this.mapper = mapper;
    }

    public Optional<DeviceRecord> find(String endpointId) {
        return mapper.find(endpointId);
    }
}