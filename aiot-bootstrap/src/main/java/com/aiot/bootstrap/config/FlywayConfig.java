// aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/FlywayConfig.java
package com.aiot.bootstrap.config;

import org.flywaydb.core.Flyway;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

/** Spring Boot 4 未自动装配 Flyway，这里显式执行迁移。 */
@Configuration
public class FlywayConfig {

    @Bean(initMethod = "migrate")
    public Flyway flyway(DataSource dataSource) {
        return Flyway.configure()
            .dataSource(dataSource)
            .locations("classpath:db/migration")
            .load();
    }
}