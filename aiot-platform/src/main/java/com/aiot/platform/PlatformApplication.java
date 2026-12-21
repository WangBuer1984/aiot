// aiot-platform/src/main/java/com/aiot/platform/PlatformApplication.java
package com.aiot.platform;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@MapperScan(value = "com.aiot.platform", sqlSessionFactoryRef = "sqlSessionFactory")
public class PlatformApplication {

    public static void main(String[] args) {
        SpringApplication.run(PlatformApplication.class, args);
    }
}