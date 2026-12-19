# AIoT 实施计划 3：`aiot-bootstrap` 接入调度

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付无状态的 HTTPS 接入调度服务：终端凭一机一证（mTLS）换取 MQTT 入口域名与短期 ES256 JWT，Bootstrap 同时把签发公钥发布到 Redis。

**Architecture:** 终端先请求 `POST /v1/bootstrap/endpoint`。Tomcat 在 TLS 握手阶段完成客户端证书校验，控制器从 `jakarta.servlet.request.X509Certificate` 取证书，映射到 `endpointId`，核对设备未禁用、证书未吊销，再签发带随机过期抖动的 JWT。设备与证书档案存 PostgreSQL（Flyway 迁移），本地缓存兜底；签发公钥写入 Redis `aiot:jwt:keys`，Broker 按计划 1 的 `JwtKeyRefresher` 加载。

**Tech Stack:** Java 25、Maven 3.9+、Spring Boot 4.0.10（Web、JDBC、Actuator）、PostgreSQL 16、Flyway、Lettuce、`nimbus-jose-jwt`、Testcontainers。

**Spec:** `docs/superpowers/specs/2026-12-17-aiot-architecture-design.md`（7.4 节）

**前置计划:** 计划 1（Broker 已实现）、计划 2（下行与集群治理已实现）

## Global Constraints

- Bootstrap 无状态，与 OpenAPI 隔离部署；只读 PostgreSQL，不写业务数据。
- 强制 HTTPS 与 mTLS 一机一证；客户端证书 CN 必须等于 `endpointId`，证书序列号必须已登记且未吊销。
- 只接受 ES256；JWT 的 `exp` 在 24 小时基础上叠加 ±2 小时随机抖动；`kid` 与公钥一起发布到 Redis。
- 响应只下发负载均衡域名，不下发单个 Broker 地址。
- 终端缓存优先：响应必须包含缓存有效期、推荐 Keep Alive 与重连退避参数。
- 生产配置必须显式设置信任库与签发私钥；测试使用自签证书与临时 PostgreSQL/Valkey 容器。
- 指标与就绪探针沿用计划 2 的低基数约束，禁止 `endpointId` 作为标签。

## Review Focus

1. **客户端证书 CN 与登记的 endpointId 不一致**：必须拒绝，不能按证书序列号猜测身份。
2. **证书已过期或已吊销**：必须拒绝，并返回可区分的错误原因。
3. **设备被禁用**：必须拒绝换票，即使证书与 JWT 都有效。
4. **Redis 不可用**：换票可以继续（公钥发布失败只告警），但不能让 Broker 误以为密钥被清空。
5. **同一终端并发换票**：两次响应都应有效，`jti` 不同，`exp` 抖动独立。

---

## 文件结构

| 文件 | 职责 |
| --- | --- |
| `aiot-bootstrap/pom.xml` | 模块依赖：Web、JDBC、Flyway、PostgreSQL、Lettuce、Testcontainers |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/BootstrapApplication.java` | 启动类 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapProperties.java` | 入口池、JWT、TLS、数据库配置 |
| `aiot-bootstrap/src/main/resources/db/migration/V1__device_certificate.sql` | 设备与证书表 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/DeviceRecord.java` | 设备档案 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/CertificateRecord.java` | 证书档案 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java` | JDBC 设备查询 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/CertificateRepository.java` | JDBC 证书查询 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/ClientCertificateVerifier.java` | 证书 → endpointId |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java` | 校验、签发、发布公钥 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/JwtKeyPublisher.java` | Redis 公钥发布 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapController.java` | `POST /v1/bootstrap/endpoint` |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapResponse.java` | 响应 DTO |
| `aiot-bootstrap/src/main/resources/application.yml` | TLS、数据库、Redis、管理端口 |
| `aiot-bootstrap/src/test/java/com/aiot/bootstrap/...` | 容器与控制器测试 |

---

### Task 1: 模块骨架、配置与数据库迁移

**Files:**
- Modify: `pom.xml`（增加 `aiot-bootstrap` 模块）
- Create: `aiot-bootstrap/pom.xml`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/BootstrapApplication.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapProperties.java`
- Create: `aiot-bootstrap/src/main/resources/db/migration/V1__device_certificate.sql`
- Create: `aiot-bootstrap/src/main/resources/application.yml`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/BootstrapMigrationTest.java`

**Interfaces:**
- Produces: `BootstrapProperties`（`entryHosts: List<String>`、`jwtTtl: Duration`、`jwtJitter: Duration`、`jwtKid: String`、`jwtPrivateKey: String`、`redisUri`、`keepAliveSeconds`、`retryAfterMs`、`jitterMs`、`cacheTtl`）。
- 数据库表：`device(endpoint_id PK, product_id, product_revision, scope, enabled, created_at)`、`device_certificate(serial_number PK, endpoint_id FK, subject_dn, not_after, revoked_at)`。

- [ ] **Step 1: 写迁移测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/BootstrapMigrationTest.java
package com.aiot.bootstrap;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest
class BootstrapMigrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired JdbcTemplate jdbc;

    @Test
    void appliesDeviceAndCertificateSchema() {
        Integer tables = jdbc.queryForObject(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name IN ('device','device_certificate')", Integer.class);
        assertEquals(2, tables);
        Integer endpointColumn = jdbc.queryForObject(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name='device' AND column_name='endpoint_id'", Integer.class);
        assertEquals(1, endpointColumn);
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapMigrationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，模块或迁移不存在。

- [ ] **Step 3: 创建模块与迁移**

在根 `pom.xml` 的 `<modules>` 增加 `aiot-bootstrap`。

`aiot-bootstrap/pom.xml` 依赖：

```xml
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-web</artifactId></dependency>
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-jdbc</artifactId></dependency>
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-actuator</artifactId></dependency>
<dependency><groupId>org.flywaydb</groupId><artifactId>flyway-core</artifactId></dependency>
<dependency><groupId>org.flywaydb</groupId><artifactId>flyway-database-postgresql</artifactId></dependency>
<dependency><groupId>org.postgresql</groupId><artifactId>postgresql</artifactId><scope>runtime</scope></dependency>
<dependency><groupId>io.lettuce</groupId><artifactId>lettuce-core</artifactId></dependency>
<dependency><groupId>com.aiot</groupId><artifactId>aiot-common</artifactId><version>${project.version}</version></dependency>
<dependency><groupId>org.testcontainers</groupId><artifactId>postgresql</artifactId><scope>test</scope></dependency>
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-test</artifactId><scope>test</scope></dependency>
```

`V1__device_certificate.sql`：

```sql
CREATE TABLE device (
    endpoint_id      TEXT PRIMARY KEY,
    product_id       TEXT NOT NULL,
    product_revision TEXT NOT NULL,
    scope            TEXT NOT NULL,
    enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE device_certificate (
    serial_number TEXT PRIMARY KEY,
    endpoint_id   TEXT NOT NULL REFERENCES device(endpoint_id),
    subject_dn    TEXT NOT NULL,
    not_after     TIMESTAMPTZ NOT NULL,
    revoked_at    TIMESTAMPTZ
);

CREATE INDEX device_certificate_endpoint_idx ON device_certificate(endpoint_id);
```

`BootstrapApplication` 加 `@SpringBootApplication` 与 `@EnableConfigurationProperties(BootstrapProperties.class)`；`application.yml` 配 `spring.flyway.enabled=true`、`server.ssl.client-auth=need`、管理端口 `9092`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapMigrationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，两张表与列存在。

- [ ] **Step 5: 提交**

```bash
git add pom.xml aiot-bootstrap
git commit -m "build: 接入调度模块、配置与设备证书迁移"
```

---

### Task 2: 设备与证书仓储

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/DeviceRecord.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/CertificateRecord.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/CertificateRepository.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository/RepositoryTest.java`

**Interfaces:**
- Produces:
  - `record DeviceRecord(String endpointId, String productId, String productRevision, String scope, boolean enabled)`
  - `record CertificateRecord(String serialNumber, String endpointId, String subjectDn, Instant notAfter, Instant revokedAt)`
  - `Optional<DeviceRecord> DeviceRepository.find(String endpointId)`
  - `Optional<CertificateRecord> CertificateRepository.find(String serialNumber)`

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository/RepositoryTest.java
package com.aiot.bootstrap.repository;

import com.aiot.bootstrap.domain.CertificateRecord;
import com.aiot.bootstrap.domain.DeviceRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest
class RepositoryTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired DeviceRepository devices;
    @Autowired CertificateRepository certificates;
    @Autowired JdbcTemplate jdbc;

    @Test
    void findsEnabledDeviceAndItsCertificate() {
        jdbc.update("INSERT INTO device(endpoint_id, product_id, product_revision, scope) VALUES ('tbox-017','p1','r1','prod')");
        jdbc.update("INSERT INTO device_certificate(serial_number, endpoint_id, subject_dn, not_after) VALUES ('AA','tbox-017','CN=tbox-017', now() + interval '1 day')");

        DeviceRecord device = devices.find("tbox-017").orElseThrow();
        assertTrue(device.enabled());
        assertEquals("p1", device.productId());

        CertificateRecord certificate = certificates.find("AA").orElseThrow();
        assertEquals("tbox-017", certificate.endpointId());
        assertNull(certificate.revokedAt());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='RepositoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，仓储类型不存在。

- [ ] **Step 3: 实现 JDBC 仓储**

`DeviceRepository` 用 `JdbcTemplate.query` 与 `DataClassRowMapper`；`CertificateRepository` 同理。序列号统一按大写十六进制存储与查询。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='RepositoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository
git commit -m "feat: 设备与证书 JDBC 仓储"
```

---

### Task 3: 证书身份校验

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/ClientCertificateVerifier.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/ClientCertificateVerifierTest.java`

**Interfaces:**
- Produces: `Optional<String> endpointIdFor(X509Certificate certificate)`（取 CN，必须非空且不含 `/`、`+`、`#`、`:`）；`boolean isRevoked(CertificateRecord certificate, Instant now)`；`boolean isExpired(CertificateRecord certificate, Instant now)`。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/ClientCertificateVerifierTest.java
package com.aiot.bootstrap.service;

import org.junit.jupiter.api.Test;
import java.security.cert.X509Certificate;
import java.time.Instant;
import static org.junit.jupiter.api.Assertions.*;

class ClientCertificateVerifierTest {

    private final ClientCertificateVerifier verifier = new ClientCertificateVerifier();

    @Test
    void rejectsCertificatesWithoutAValidCn() throws Exception {
        assertNull(verifier.endpointIdFor(TestCertificates.cn("tbox/017")));
        assertNull(verifier.endpointIdFor(TestCertificates.cn("")));
        assertEquals("tbox-017", verifier.endpointIdFor(TestCertificates.cn("tbox-017")).orElseThrow());
    }

    @Test
    void expiredOrRevokedCertificatesAreRejected() {
        Instant now = Instant.parse("2026-12-19T00:00:00Z");
        CertificateRecord valid = new CertificateRecord("AA", "tbox-017", "CN=tbox-017", now.plusSeconds(60), null);
        CertificateRecord expired = new CertificateRecord("AA", "tbox-017", "CN=tbox-017", now.minusSeconds(1), null);
        CertificateRecord revoked = new CertificateRecord("AA", "tbox-017", "CN=tbox-017", now.plusSeconds(60), now);

        assertFalse(verifier.isExpired(valid, now));
        assertTrue(verifier.isExpired(expired, now));
        assertFalse(verifier.isRevoked(valid, now));
        assertTrue(verifier.isRevoked(revoked, now));
    }
}
```

`TestCertificates` 是测试工具类，放在 `aiot-bootstrap/src/test/java/com/aiot/bootstrap/TestCertificates.java`：用 `CertificateFactory.getInstance("X.509")` 解析两段内置 PEM（一段 `CN=tbox-017`，一段 `CN=tbox/017`），避免引入 Bouncy Castle。

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='ClientCertificateVerifierTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，`ClientCertificateVerifier` 不存在。

- [ ] **Step 3: 实现证书校验**

`endpointIdFor` 取 `getSubjectX500Principal().getName(X500Principal.RFC2253)` 中第一个 `CN=`；拒绝包含 `/ + # :` 或空白的值。`isExpired`/`isRevoked` 只比较时间，不访问数据库。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='ClientCertificateVerifierTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/service aiot-bootstrap/src/test/java/com/aiot/bootstrap/service
git commit -m "feat: 客户端证书身份校验"
```

---

### Task 4: JWT 签发与公钥发布

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapTokenService.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/JwtKeyPublisher.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapTokenServiceTest.java`

**Interfaces:**
- Consumes: `aiot-common` 的 `DeviceJwtIssuer`、`DeviceClaims`、`EcKeys`。
- Produces:
  - `String issue(DeviceRecord device, Instant now)`：`exp = now + jwtTtl ± random(0..jwtJitter)`；`jti` 为 UUIDv7 字符串；`aclVersion=1`。
  - `CompletionStage<Boolean> JwtKeyPublisher.publish(String kid, ECPublicKey key)`：`HSET aiot:jwt:keys <kid> <base64 DER>`。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapTokenServiceTest.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class BootstrapTokenServiceTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    @Test
    void issuesJitteredTokenAndPublishesPublicKey() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();

        RedisClient redis = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        try (var connection = redis.connect()) {
            JwtKeyPublisher publisher = new JwtKeyPublisher(connection.async());
            BootstrapTokenService service = new BootstrapTokenService(
                "k1", pair.getPrivate(), Duration.ofHours(24), Duration.ofHours(2), publisher);

            Instant now = Instant.parse("2026-12-19T00:00:00Z");
            DeviceRecord device = new DeviceRecord("tbox-017", "p1", "r1", "prod", true);
            String token = service.issue(device, now);

            DeviceJwtVerifier verifier = new DeviceJwtVerifier();
            verifier.replaceKeys(java.util.Map.of("k1", (java.security.interfaces.ECPublicKey) pair.getPublic()));
            var claims = verifier.verify(token, now);
            assertEquals("tbox-017", claims.endpointId());
            assertEquals("p1", claims.productId());
            long seconds = claims.expiresAt().getEpochSecond() - now.getEpochSecond();
            assertTrue(seconds >= 22 * 3600 && seconds <= 26 * 3600, "jitter window: " + seconds);

            assertEquals(1, connection.sync().hkeys("aiot:jwt:keys").size());
        } finally {
            redis.shutdown();
        }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapTokenServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，服务类型不存在。

- [ ] **Step 3: 实现签发与发布**

`BootstrapTokenService` 使用 `DeviceJwtIssuer`；抖动用 `ThreadLocalRandom.current().nextLong(-jitter, jitter + 1)`。`JwtKeyPublisher` 用 Lettuce `hset`，失败只记录日志并返回 false，不阻断换票。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapTokenServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/service aiot-bootstrap/src/test/java/com/aiot/bootstrap/service
git commit -m "feat: JWT 签发与公钥发布"
```

---

### Task 5: 换票接口

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapController.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapResponse.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/BootstrapControllerTest.java`

**Interfaces:**
- Produces:
  - `POST /v1/bootstrap/endpoint` → `BootstrapResponse(List<String> lbHosts, String jwt, long ttlSeconds, int keepAliveSeconds, long retryAfterMs, long jitterMs)`。
  - `BootstrapService.issue(X509Certificate certificate, Instant now): BootstrapResponse`，失败抛 `BootstrapException(Reason)`；`Reason` 取值 `INVALID_CERTIFICATE`、`UNKNOWN_CERTIFICATE`、`DEVICE_DISABLED`、`CERTIFICATE_REVOKED`、`CERTIFICATE_EXPIRED`、`DATABASE_UNAVAILABLE`。
  - 控制器把 `BootstrapException` 映射为 HTTP 403，响应体 `{"reason":"..."}`。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/BootstrapControllerTest.java
package com.aiot.bootstrap.web;

import com.aiot.bootstrap.service.BootstrapService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(BootstrapController.class)
class BootstrapControllerTest {

    @Autowired MockMvc mvc;
    @Autowired BootstrapService service;

    @TestConfiguration
    static class Config {
        @Bean BootstrapService bootstrapService() {
            return mock(BootstrapService.class);
        }
    }

    @Test
    void returnsBootstrapPayloadForAnAuthenticatedCertificate() throws Exception {
        when(service.issue(any(), any())).thenReturn(
            new BootstrapResponse(java.util.List.of("lb.example.com:8883"), "jwt", 86400, 60, 1000, 500));

        mvc.perform(post("/v1/bootstrap/endpoint").with(req -> {
                req.setAttribute("jakarta.servlet.request.X509Certificate",
                    new java.security.cert.X509Certificate[]{TestCertificates.cn("tbox-017")});
                return req;
            }))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.lbHosts[0]").value("lb.example.com:8883"))
            .andExpect(jsonPath("$.jwt").value("jwt"));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，控制器不存在。

- [ ] **Step 3: 实现控制器与服务**

`BootstrapService.issue`：取证书 → `endpointIdFor` → 查设备（存在且 enabled）→ 查证书（序列号匹配、未吊销、未过期）→ 签发 JWT → 返回响应。`BootstrapController` 用 `@RestControllerAdvice` 把 `BootstrapException` 映射为 403。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/web aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java aiot-bootstrap/src/test/java/com/aiot/bootstrap/web
git commit -m "feat: 接入调度换票接口"
```

---

### Task 6: mTLS 配置、缓存与运行手册

**Files:**
- Modify: `aiot-bootstrap/src/main/resources/application.yml`
- Modify: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java`（设备缓存）
- Modify: `docs/ops/broker-runbook.md`（增加 Bootstrap 章节）
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapServiceTest.java`

**Interfaces:**
- Produces:
  - `server.ssl.client-auth=need`、`server.ssl.trust-store`、`server.ssl.key-store` 配置。
  - 设备档案本地缓存（Caffeine 或 `ConcurrentHashMap` + 过期时间），TTL 默认 30 秒；数据库不可用时返回缓存，缓存未命中返回 503。
  - 运行手册增加：Bootstrap 端口、证书配置、Redis 公钥、换票响应字段。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapServiceTest.java
package com.aiot.bootstrap.service;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class BootstrapServiceTest {

    @Test
    void disabledDeviceIsRejectedBeforeTokenIssuance() {
        // 用内存仓储构造：设备存在但 enabled=false
        var devices = mock(com.aiot.bootstrap.repository.DeviceRepository.class);
        var certificates = mock(com.aiot.bootstrap.repository.CertificateRepository.class);
        when(devices.find("tbox-017")).thenReturn(java.util.Optional.of(
            new com.aiot.bootstrap.domain.DeviceRecord("tbox-017", "p1", "r1", "prod", false)));
        BootstrapService service = new BootstrapService(
            devices, certificates, mock(BootstrapTokenService.class), new ClientCertificateVerifier());
        BootstrapException error = assertThrows(BootstrapException.class,
            () -> service.issue(TestCertificates.cn("tbox-017"), Instant.parse("2026-12-19T00:00:00Z")));
        assertEquals(BootstrapException.Reason.DEVICE_DISABLED, error.reason());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，服务或缓存逻辑不完整。

- [ ] **Step 3: 实现缓存与 mTLS 配置**

`BootstrapService` 增加 `DeviceCache`（简单 `ConcurrentHashMap<String, CachedDevice>`，带 `expiresAt`）；数据库查询异常时若缓存未过期则使用缓存，否则抛 `BootstrapException(Reason.DATABASE_UNAVAILABLE)` → 503。`application.yml` 增加：

```yaml
server:
  ssl:
    client-auth: need
    trust-store: ${AIOT_TRUST_STORE:classpath:truststore.p12}
    trust-store-password: ${AIOT_TRUST_STORE_PASSWORD:}
    key-store: ${AIOT_KEY_STORE:classpath:keystore.p12}
    key-store-password: ${AIOT_KEY_STORE_PASSWORD:}
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 更新运行手册并提交**

运行手册增加：Bootstrap 端口 `9443`、管理端口 `9092`、证书与信任库配置、`aiot:jwt:keys` 发布、换票响应字段与终端缓存要求。

```bash
git add aiot-bootstrap/src/main docs/ops/broker-runbook.md aiot-bootstrap/src/test
git commit -m "feat: Bootstrap mTLS、设备缓存与运行手册"
```

---

## 完成标准与交接

- [ ] 全量 `mvn test` 通过：`aiot-common`、`aiot-contract`、`aiot-broker`、`aiot-bootstrap` 四个模块无失败、无跳过。
- [ ] PostgreSQL 容器迁移创建 `device` 与 `device_certificate` 两表；仓储查询与吊销/禁用判断通过。
- [ ] 自签客户端证书换票成功；CN 不匹配、证书吊销/过期、设备禁用分别返回 403 且原因可区分。
- [ ] Redis 中出现 `aiot:jwt:keys` 公钥，Broker 的 `JwtKeyRefresher` 可加载。
- [ ] 运行手册记录 Bootstrap 的证书、端口、响应字段与缓存要求。

## 与规格的对应

| 规格 | 计划任务 |
| --- | --- |
| 7.4 两阶段建连与 mTLS | Task 1、3、5、6 |
| 7.4 JWT 签发与 `exp` 抖动 | Task 4 |
| 7.4 入口域名、Keep Alive、退避参数 | Task 5 |
| 7.4 Redis 公钥发布 | Task 4 |
| 7.4 设备档案缓存兜底 | Task 6 |
| 计划 1 运行手册的手工 HSET 替换 | Task 4、6 |
