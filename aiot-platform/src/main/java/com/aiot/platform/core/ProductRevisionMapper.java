// aiot-platform/src/main/java/com/aiot/platform/core/ProductRevisionMapper.java
package com.aiot.platform.core;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.Optional;

@Mapper
public interface ProductRevisionMapper {

    Optional<ProductRevision> find(@Param("productId") String productId, @Param("revision") String revision);

    void insertProductForTest(@Param("productId") String productId, @Param("name") String name);

    void insertRevisionForTest(
        @Param("productId") String productId,
        @Param("revision") String revision,
        @Param("payloadFormat") String payloadFormat,
        @Param("wireEncoding") String wireEncoding,
        @Param("frameMaxBytes") int frameMaxBytes,
        @Param("pluginId") String pluginId
    );
}