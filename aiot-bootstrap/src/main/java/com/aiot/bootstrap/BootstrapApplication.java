// aiot-bootstrap/src/main/java/com/aiot/bootstrap/BootstrapApplication.java
package com.aiot.bootstrap;

import com.aiot.bootstrap.config.BootstrapProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.mybatis.spring.annotation.MapperScan;

@SpringBootApplication
@EnableConfigurationProperties(BootstrapProperties.class)
@MapperScan("com.aiot.bootstrap.mapper")
public class BootstrapApplication {

    public static void main(String[] args) {
        SpringApplication.run(BootstrapApplication.class, args);
    }
}
