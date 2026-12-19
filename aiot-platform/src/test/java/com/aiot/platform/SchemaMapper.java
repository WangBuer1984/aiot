// aiot-platform/src/test/java/com/aiot/platform/SchemaMapper.java
package com.aiot.platform;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/** 测试专用：只读 information_schema，不参与生产代码。 */
@Mapper
public interface SchemaMapper {

    int countTables(@Param("names") List<String> names);
}