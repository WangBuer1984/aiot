# AIoT 实施计划 3：`aiot-bootstrap` 接入调度

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付无状态的 HTTPS 接入调度服务：终端在入口负载均衡完成 mTLS 后，由 Bootstrap 根据 LB 注入的已验证身份签发短期 ES256 JWT，并返回 MQTT 入口域名。

**Architecture:** mTLS 在入口 LB 终止，LB 校验客户端证书链与吊销状态、剥离终端自带的身份头，并注入可信的 `X-Endpoint-Id` 与 `X-Client-Cert-Serial`。Bootstrap 只部署在 LB 之后的私有网络，用过滤器读取并校验身份头，核对设备档案（启用、产品、修订），再签发带随机过期抖动的 JWT。设备档案存 PostgreSQL（Flyway 迁移），本地缓存兜底；签发公钥写入 Redis `aiot:jwt:keys`，Broker 按计划 1 的 `JwtKeyRefresher` 加载。

**Tech Stack:** Java 25、Maven 3.9+、Spring Boot 4.0.10（Web、JDBC、Actuator）、PostgreSQL 16、Flyway、Lettuce、`nimbus-jose-jwt`、Testcontainers。

**Spec:** `docs/superpowers/specs/2026-12-17-aiot-architecture-design.md`（7.4 节，mTLS 由 LB 终止）

**前置计划:** 计划 1（Broker 已实现）、计划 2（下行与集群治理已实现）

## Global Constraints

- Bootstrap 不解析 X.509、不保存证书表；证书链校验、吊销检查和身份头注入全部由入口 LB 完成。
- Bootstrap 只接受来自 LB 的内网请求，只信任 `X-Endpoint-Id` 与 `X-Client-Cert-Serial` 两个请求头；其他来源的请求应在网络层被拒绝。
- `X-Endpoint-Id` 必须满足 `[A-Za-z0-9._-]{1,64}`，且与设备档案的 `endpoint_id` 完全一致。
- 设备必须存在且 `enabled=true` 才能换票；设备被禁用时返回 403，不签发 JWT。
- 只接受 ES256；JWT 的 `exp` 在 24 小时基础上叠加 ±2 小时随机抖动；`kid` 与公钥一起发布到 Redis。
- 响应只下发负载均衡域名，不下发单个 Broker 地址。
- 终端缓存优先：响应必须包含缓存有效期、推荐 Keep Alive 与重连退避参数。
- 生产配置必须显式设置签发私钥、数据库与 Redis；测试使用临时 PostgreSQL/Valkey 容器。
- 指标与就绪探针沿用计划 2 的低基数约束，禁止 `endpointId` 作为标签。

## Review Focus

1. **缺少或伪造身份头**：没有 `X-Endpoint-Id`、格式非法或与设备档案不一致时必须拒绝，不能回退到证书序列号猜测身份。
2. **LB 未剥离终端自带的身份头**：终端直接携带 `X-Endpoint-Id` 时，LB 必须覆盖；Bootstrap 只信任 LB 注入的值（文档与网络隔离约束）。
3. **设备被禁用**：必须拒绝换票，即使身份头与 JWT 签发都正常。
4. **Redis 不可用**：换票可以继续（公钥发布失败只告警），但不能让 Broker 误以为密钥被清空。
5. **同一终端并发换票**：两次响应都应有效，`jti` 不同，`exp` 抖动独立。

---

## 文件结构

| 文件 | 职责 |
| --- | --- |
| `aiot-bootstrap/pom.xml` | 模块依赖：Web、JDBC、Flyway、PostgreSQL、Lettuce、Testcontainers |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/BootstrapApplication.java` | 启动类 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapProperties.java` | 入口池、JWT、Redis、数据库配置 |
| `aiot-bootstrap/src/main/resources/db/migration/V1__device.sql` | 设备表 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/DeviceRecord.java` | 设备档案 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java` | JDBC 设备查询 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/TrustedEndpointFilter.java` | 读取并校验 LB 身份头 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/EndpointIdentity.java` | 请求级身份值对象 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java` | 校验、签发、发布公钥 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapTokenService.java` | JWT 签发 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/JwtKeyPublisher.java` | Redis 公钥发布 |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapController.java` | `POST /v1/bootstrap/endpoint` |
| `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/BootstrapResponse.java` | 响应 DTO |
| `aiot-bootstrap/src/main/resources/application.yml` | 数据库、Redis、管理端口 |
| `aiot-bootstrap/src/test/java/com/aiot/bootstrap/...` | 容器、过滤器与控制器测试 |

---

### Task 1: 模块骨架、配置与设备表迁移

**Files:**
- Modify: `pom.xml`（增加 `aiot-bootstrap` 模块）
- Create: `aiot-bootstrap/pom.xml`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/BootstrapApplication.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/config/BootstrapProperties.java`
- Create: `aiot-bootstrap/src/main/resources/db/migration/V1__device.sql`
- Create: `aiot-bootstrap/src/main/resources/application.yml`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/BootstrapMigrationTest.java`

**Interfaces:**
- Produces: `BootstrapProperties`（`entryHosts: List<String>`、`jwtTtl: Duration`、`jwtJitter: Duration`、`jwtKid: String`、`jwtPrivateKey: String`、`redisUri: String`、`keepAliveSeconds: int`、`retryAfterMs: long`、`jitterMs: long`、`cacheTtl: Duration`）。
- 数据库表：`device(endpoint_id PK, product_id, product_revision, scope, enabled, created_at)`。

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
    void appliesDeviceSchema() {
        Integer tables = jdbc.queryForObject(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'device'", Integer.class);
        assertEquals(1, tables);
        Integer enabledColumn = jdbc.queryForObject(
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name='device' AND column_name='enabled'", Integer.class);
        assertEquals(1, enabledColumn);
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
<dependency><groupId>org.testcontainers</groupId><artifactId>testcontainers-junit-jupiter</artifactId><scope>test</scope></dependency>
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-test</artifactId><scope>test</scope></dependency>
```

`V1__device.sql`：

```sql
CREATE TABLE device (
    endpoint_id      TEXT PRIMARY KEY,
    product_id       TEXT NOT NULL,
    product_revision TEXT NOT NULL,
    scope            TEXT NOT NULL,
    enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`BootstrapApplication` 加 `@SpringBootApplication` 与 `@EnableConfigurationProperties(BootstrapProperties.class)`；`application.yml` 配 `spring.flyway.enabled=true`、管理端口 `9092`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapMigrationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`device` 表与 `enabled` 列存在。

- [ ] **Step 5: 提交**

```bash
git add pom.xml aiot-bootstrap
git commit -m "build: 接入调度模块、配置与设备表迁移"
```

---

### Task 2: 设备仓储

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain/DeviceRecord.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository/DeviceRepository.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository/DeviceRepositoryTest.java`

**Interfaces:**
- Produces:
  - `record DeviceRecord(String endpointId, String productId, String productRevision, String scope, boolean enabled)`
  - `Optional<DeviceRecord> DeviceRepository.find(String endpointId)`

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository/DeviceRepositoryTest.java
package com.aiot.bootstrap.repository;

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
class DeviceRepositoryTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired DeviceRepository devices;
    @Autowired JdbcTemplate jdbc;

    @Test
    void findsEnabledAndDisabledDevices() {
        jdbc.update("INSERT INTO device(endpoint_id, product_id, product_revision, scope) VALUES ('tbox-017','p1','r1','prod')");
        jdbc.update("INSERT INTO device(endpoint_id, product_id, product_revision, scope, enabled) VALUES ('tbox-018','p1','r1','prod', false)");

        DeviceRecord enabled = devices.find("tbox-017").orElseThrow();
        assertTrue(enabled.enabled());
        assertEquals("p1", enabled.productId());
        assertEquals("r1", enabled.productRevision());

        assertFalse(devices.find("tbox-018").orElseThrow().enabled());
        assertTrue(devices.find("missing").isEmpty());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='DeviceRepositoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，仓储类型不存在。

- [ ] **Step 3: 实现 JDBC 仓储**

`DeviceRepository` 用 `JdbcTemplate.query` 与 `DataClassRowMapper`；只按 `endpoint_id` 查询，不做模糊匹配。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='DeviceRepositoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/domain aiot-bootstrap/src/main/java/com/aiot/bootstrap/repository aiot-bootstrap/src/test/java/com/aiot/bootstrap/repository
git commit -m "feat: 设备 JDBC 仓储"
```

---

### Task 3: 可信身份头过滤器

**Files:**
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/EndpointIdentity.java`
- Create: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/web/TrustedEndpointFilter.java`
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/TrustedEndpointFilterTest.java`

**Interfaces:**
- Produces:
  - `record EndpointIdentity(String endpointId, String certificateSerial)`
  - `Optional<EndpointIdentity> TrustedEndpointFilter.identityFrom(String endpointIdHeader, String serialHeader)`：`endpointId` 必须匹配 `^[A-Za-z0-9._-]{1,64}$`；`certificateSerial` 可为空。
  - 过滤器把身份放入请求属性 `aiot.endpoint.identity`；缺失或非法时返回 403 `{"reason":"INVALID_ENDPOINT_IDENTITY"}`。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/web/TrustedEndpointFilterTest.java
package com.aiot.bootstrap.web;

import org.junit.jupiter.api.Test;
import java.util.Optional;
import static org.junit.jupiter.api.Assertions.*;

class TrustedEndpointFilterTest {

    private final TrustedEndpointFilter filter = new TrustedEndpointFilter();

    @Test
    void acceptsWellFormedIdentityAndRejectsEverythingElse() {
        assertEquals(Optional.of(new EndpointIdentity("tbox-017", "AA")),
            filter.identityFrom("tbox-017", "AA"));
        assertTrue(filter.identityFrom("", "AA").isEmpty());
        assertTrue(filter.identityFrom("tbox/017", "AA").isEmpty());
        assertTrue(filter.identityFrom("tbox 017", "AA").isEmpty());
        assertTrue(filter.identityFrom(null, "AA").isEmpty());
        assertTrue(filter.identityFrom("a".repeat(65), "AA").isEmpty());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='TrustedEndpointFilterTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，过滤器类型不存在。

- [ ] **Step 3: 实现过滤器**

`TrustedEndpointFilter extends OncePerRequestFilter`：只对 `/v1/bootstrap/**` 生效；读取 `X-Endpoint-Id` 与 `X-Client-Cert-Serial`，校验通过后设置请求属性并继续；否则写 403 JSON。注释写明：LB 必须剥离终端自带的同名头，Bootstrap 只部署在 LB 之后。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='TrustedEndpointFilterTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/web aiot-bootstrap/src/test/java/com/aiot/bootstrap/web
git commit -m "feat: LB 可信身份头过滤器"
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
  - `BootstrapService(DeviceRepository devices, BootstrapTokenService tokens, Duration cacheTtl)`；`issue(EndpointIdentity identity, Instant now): BootstrapResponse`，失败抛 `BootstrapException(Reason)`；`Reason` 取值 `DEVICE_NOT_FOUND`、`DEVICE_DISABLED`、`DATABASE_UNAVAILABLE`。
  - 控制器把 `BootstrapException` 映射为 HTTP 403（设备不存在/禁用）或 503（数据库不可用），响应体 `{"reason":"..."}`。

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
    void returnsBootstrapPayloadForTrustedIdentity() throws Exception {
        when(service.issue(any(), any())).thenReturn(
            new BootstrapResponse(java.util.List.of("lb.example.com:8883"), "jwt", 86400, 60, 1000, 500));

        mvc.perform(post("/v1/bootstrap/endpoint")
                .header("X-Endpoint-Id", "tbox-017")
                .header("X-Client-Cert-Serial", "AA"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.lbHosts[0]").value("lb.example.com:8883"))
            .andExpect(jsonPath("$.jwt").value("jwt"));
    }

    @Test
    void rejectsMissingIdentityHeader() throws Exception {
        mvc.perform(post("/v1/bootstrap/endpoint"))
            .andExpect(status().isForbidden())
            .andExpect(jsonPath("$.reason").value("INVALID_ENDPOINT_IDENTITY"));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，控制器或过滤器不存在。

- [ ] **Step 3: 实现控制器与服务**

`BootstrapService.issue`：按 `identity.endpointId()` 查设备；不存在抛 `DEVICE_NOT_FOUND`，`enabled=false` 抛 `DEVICE_DISABLED`；数据库异常且缓存未命中抛 `DATABASE_UNAVAILABLE`；通过后签发 JWT 并返回响应。控制器从请求属性读取 `EndpointIdentity`；缺失时返回 403。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-bootstrap/src/main/java/com/aiot/bootstrap/web aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java aiot-bootstrap/src/test/java/com/aiot/bootstrap/web
git commit -m "feat: 接入调度换票接口"
```

---

### Task 6: 设备缓存、运行手册与全量回归

**Files:**
- Modify: `aiot-bootstrap/src/main/java/com/aiot/bootstrap/service/BootstrapService.java`（设备缓存）
- Modify: `aiot-bootstrap/src/main/resources/application.yml`
- Modify: `docs/ops/broker-runbook.md`（增加 Bootstrap 章节）
- Test: `aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapServiceTest.java`

**Interfaces:**
- Produces:
  - 设备档案本地缓存（`ConcurrentHashMap` + 过期时间），TTL 默认 30 秒；数据库不可用时返回未过期缓存，缓存未命中抛 `DATABASE_UNAVAILABLE`。
  - 运行手册增加：LB 终止 mTLS、身份头注入与剥离、Bootstrap 内网端口、Redis 公钥、换票响应字段。

- [ ] **Step 1: 写失败测试**

```java
// aiot-bootstrap/src/test/java/com/aiot/bootstrap/service/BootstrapServiceTest.java
package com.aiot.bootstrap.service;

import com.aiot.bootstrap.domain.DeviceRecord;
import com.aiot.bootstrap.repository.DeviceRepository;
import com.aiot.bootstrap.web.EndpointIdentity;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class BootstrapServiceTest {

    @Test
    void disabledDeviceIsRejectedBeforeTokenIssuance() {
        DeviceRepository devices = mock(DeviceRepository.class);
        when(devices.find("tbox-017")).thenReturn(Optional.of(
            new DeviceRecord("tbox-017", "p1", "r1", "prod", false)));
        BootstrapService service = new BootstrapService(
            devices, mock(BootstrapTokenService.class), Duration.ofSeconds(30));

        BootstrapException error = assertThrows(BootstrapException.class,
            () -> service.issue(new EndpointIdentity("tbox-017", "AA"), Instant.parse("2026-12-19T00:00:00Z")));
        assertEquals(BootstrapException.Reason.DEVICE_DISABLED, error.reason());
    }

    @Test
    void databaseFailureFallsBackToUnexpiredCache() {
        DeviceRepository devices = mock(DeviceRepository.class);
        when(devices.find("tbox-017"))
            .thenReturn(Optional.of(new DeviceRecord("tbox-017", "p1", "r1", "prod", true)))
            .thenThrow(new RuntimeException("db down"));
        BootstrapService service = new BootstrapService(
            devices, mock(BootstrapTokenService.class), Duration.ofSeconds(30));
        EndpointIdentity identity = new EndpointIdentity("tbox-017", "AA");
        Instant now = Instant.parse("2026-12-19T00:00:00Z");

        service.issue(identity, now);
        assertDoesNotThrow(() -> service.issue(identity, now.plusSeconds(1)));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，缓存未实现或构造器不匹配。

- [ ] **Step 3: 实现缓存**

`BootstrapService` 增加 `ConcurrentHashMap<String, CachedDevice>`；查询成功写入缓存并设置 `expiresAt = now + cacheTtl`；查询抛异常时若缓存未过期则使用，否则抛 `DATABASE_UNAVAILABLE`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-bootstrap -am test -Dtest='BootstrapServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 更新运行手册并提交**

运行手册增加：

- LB 终止 mTLS，校验客户端证书链与吊销，剥离终端自带的 `X-Endpoint-Id`/`X-Client-Cert-Serial` 后重新注入。
- Bootstrap 只监听内网（默认 `9092` 管理端口，应用端口按部署配置），不得直接暴露公网。
- `aiot:jwt:keys` 由 Bootstrap 发布，Broker 通过 `JwtKeyRefresher` 加载。
- 换票响应字段：`lbHosts`、`jwt`、`ttlSeconds`、`keepAliveSeconds`、`retryAfterMs`、`jitterMs`。

```bash
git add aiot-bootstrap/src/main docs/ops/broker-runbook.md aiot-bootstrap/src/test
git commit -m "feat: Bootstrap 设备缓存与运行手册"
```

---

## 完成标准与交接

- [ ] 全量 `mvn test` 通过：`aiot-common`、`aiot-contract`、`aiot-broker`、`aiot-bootstrap` 四个模块无失败、无跳过。
- [ ] PostgreSQL 容器迁移创建 `device` 表；仓储查询与启用状态判断通过。
- [ ] 可信身份头换票成功；缺失/非法身份头返回 403；设备禁用返回 403；数据库不可用且缓存失效返回 503。
- [ ] Redis 中出现 `aiot:jwt:keys` 公钥，Broker 的 `JwtKeyRefresher` 可加载。
- [ ] 运行手册记录 LB 终止 mTLS、身份头注入与剥离、Bootstrap 内网部署、响应字段。

## 与规格的对应

| 规格 | 计划任务 |
| --- | --- |
| 7.4 两阶段建连（LB 终止 mTLS） | Task 1、3、5、6 |
| 7.4 JWT 签发与 `exp` 抖动 | Task 4 |
| 7.4 入口域名、Keep Alive、退避参数 | Task 5 |
| 7.4 Redis 公钥发布 | Task 4 |
| 7.4 设备档案缓存兜底 | Task 6 |
| 计划 1 运行手册的手工 HSET 替换 | Task 4、6 |
