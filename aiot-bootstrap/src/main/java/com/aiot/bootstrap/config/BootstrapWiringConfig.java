// aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapWiringConfig.java
package com.aiot.bootstrap.config;

import com.aiot.bootstrap.repository.DeviceRepository;
import com.aiot.bootstrap.service.BootstrapService;
import com.aiot.bootstrap.service.BootstrapTokenService;
import com.aiot.bootstrap.service.JwtKeyPublisher;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.RedisClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

/** Bootstrap 的进程内装配；JWT 私钥只在首次换票时解析，测试上下文可以不带密钥启动。 */
@Configuration
public class BootstrapWiringConfig {

    @Bean(destroyMethod = "shutdown")
    public RedisClient redisClient(BootstrapProperties properties) {
        return RedisClient.create(properties.redisUri());
    }

    @Bean
    @Lazy
    public JwtKeyPublisher jwtKeyPublisher(RedisClient redisClient) {
        return new JwtKeyPublisher(redisClient);
    }

    @Bean
    @Lazy
    public BootstrapTokenService bootstrapTokenService(
        BootstrapProperties properties, JwtKeyPublisher publisher
    ) {
        return new BootstrapTokenService(
            properties.jwtKid(),
            EcKeys.privateKeyFromBase64(properties.jwtPrivateKey()),
            EcKeys.publicKeyFromBase64(properties.jwtPublicKey()),
            properties.jwtTtl(),
            properties.jwtJitter(),
            publisher
        );
    }

    @Bean
    public org.springframework.boot.ApplicationRunner publishSigningKeyOnStartup(
        BootstrapProperties properties, JwtKeyPublisher publisher
    ) {
        return args -> {
            if (properties.jwtPrivateKey() == null || properties.jwtPrivateKey().isBlank()) {
                return; // 测试或未配置密钥的环境；生产必须显式配置
            }
            // 启动即校验密钥格式，避免首次换票才暴露 500
            com.aiot.common.auth.EcKeys.privateKeyFromBase64(properties.jwtPrivateKey());
            var publicKey = com.aiot.common.auth.EcKeys.publicKeyFromBase64(properties.jwtPublicKey());
            publisher.publish(properties.jwtKid(), publicKey);
        };
    }

    @Bean
    public BootstrapService bootstrapService(
        DeviceRepository devices,
        org.springframework.beans.factory.ObjectProvider<BootstrapTokenService> tokens,
        BootstrapProperties properties
    ) {
        return new BootstrapService(devices, properties, tokens::getObject);
    }
}