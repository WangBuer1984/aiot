// aiot-bootstrap/src/main/java/com/aiot/bootstrap/mapper/DeviceMapper.java
package com.aiot.bootstrap.mapper;

import com.aiot.bootstrap.domain.DeviceRecord;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.Optional;

@Mapper
public interface DeviceMapper {

    Optional<DeviceRecord> find(@Param("endpointId") String endpointId);

    /** 仅测试夹具使用。 */
    void insertForTest(
        @Param("endpointId") String endpointId,
        @Param("productId") String productId,
        @Param("productRevision") String productRevision,
        @Param("scope") String scope,
        @Param("enabled") boolean enabled
    );
}