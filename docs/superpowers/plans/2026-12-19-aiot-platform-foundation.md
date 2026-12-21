# AIoT 实施计划 4：`aiot-platform` 基座与上行

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付无状态的平台基座：消费 Broker 写入的上行原帧，按接入时的产品修订选择协议插件解码，把标准信号写入按产品划分的对外 Topic；同时消费会话事件生成连接记录，并提供查询接口。

**Architecture:** `aiot-platform` 是一个 Spring Boot 无状态制品，进程内分 `protocol`、`core`、`router`、`openapi` 四块。三级接入 Topic 各自独立消费池；每条 Kafka 记录带 `productId`/`productRevision`，平台按记录头选择不可变的产品修订快照解码，不按当前版本猜。解码结果经 `aiot-router` 写入 `aiot.uplink.{product}.v1`；会话事件按 `eventId` 去重、按 `connectionId` 合并为连接记录。PostgreSQL 只存控制面元数据与历史，Broker 不连接。

**Tech Stack:** Java 25、Maven 3.9+、Spring Boot 4.0.10（Web、Actuator）、MyBatis-Plus 3.5.16（Boot 3 starter + 显式 SqlSessionFactory，XML mapper 位于 `resources/mapper/`）、PostgreSQL 16、Flyway、Kafka 客户端 4.4.0、Lettuce、Protobuf 4.37.0、Testcontainers。

**Spec:** `docs/superpowers/specs/2026-12-17-aiot-architecture-design.md`（2.3、3.3、4、5.2 第 6 条、7.1、8.3）

**前置计划:** 计划 1（Broker 上行与会话事件）、计划 3（设备表与 Bootstrap）

## Global Constraints

- `aiot-platform` 无状态，任何实例可处理任何记录；状态只在 Kafka、PostgreSQL、Redis/Valkey。
- 解码必须使用记录头里的 `productRevision`；缺少快照或版本未知时保留原始上下文进死信 Topic，禁止回退到当前版本。
- 遥测处理不依赖 `ONLINE` 会话事件已入库；`control` 与 `telemetry` 的消费顺序不保证。
- 接入消费者只在结果成功写出后推进连续完成的偏移量；崩溃重放保留 `eventId`，下游幂等。
- 每级 Topic 使用独立消费池；P0 不被补传阻塞。
- 帧长上限、流式有界解压、死信 Topic 是硬性护栏；解码结果使用紧凑基本类型数组，不逐点创建对象。
- 对外 Topic 固定为 `aiot.uplink.{product}.v1`、`aiot.presence.v1`、`aiot.receipts.v1`；不提供动态订阅或字段投影。
- 指标只用低基数标签，禁止 `endpointId` 作为标签。
- 生产数据访问统一使用 MyBatis-Plus（Boot 3 starter 3.5.16），Mapper 接口加 `src/main/resources/mapper/*.xml`；不新增 `JdbcTemplate` 生产代码。测试夹具也优先使用 Mapper。

## Review Focus

1. **记录头版本与当前产品修订不一致**：必须按记录头版本解码；快照缺失进死信，不能按新版本解。
2. **`control` 消费延迟时先到 `telemetry`**：遥测仍能解码并写出，不等待 `ONLINE` 入库。
3. **同一 `eventId` 重复投递**：只合并一次连接记录，迟到离线不覆盖新连接。
4. **超长帧或解压膨胀**：被护栏拦截并进死信，不进入解码器堆内存。
5. **节点心跳过期**：未闭合连接被标记为估计离线，真实离线后到时以真实时间为准。

---

## 文件结构

| 文件 | 职责 |
| --- | --- |
| `aiot-db/pom.xml` + `src/main/resources/db/migration/V1__device.sql`、`V2__product_connection.sql` | 共享迁移；Bootstrap 与 Platform 共用 |
| `aiot-platform/pom.xml` | 平台模块依赖 |
| `aiot-platform/src/main/java/com/aiot/platform/PlatformApplication.java` | 启动类 |
| `com/aiot/platform/config/PlatformProperties.java` | Kafka、Redis、消费池、护栏 |
| `com/aiot/platform/core/ProductRevision.java` | 不可变产品修订快照 |
| `com/aiot/platform/core/ProductRevisionMapper.java` + `resources/mapper/ProductRevisionMapper.xml` | MyBatis-Plus 查询 |
| `com/aiot/platform/core/ProductSnapshotPublisher.java` | Redis 快照发布 |
| `com/aiot/platform/protocol/ProtocolPlugin.java` | 插件接口 |
| `com/aiot/platform/protocol/DecodedBatch.java` | 紧凑解码批次 |
| `com/aiot/platform/protocol/PluginRegistry.java` | 按 `pluginId` 选择插件 |
| `com/aiot/platform/protocol/FrameGuard.java` | 帧长与有界解压 |
| `com/aiot/platform/protocol/demo/DemoHexPlugin.java` | 演示厂商 HEX 插件 |
| `com/aiot/platform/protocol/demo/DemoProtobufPlugin.java` | 演示 Protobuf 插件 |
| `aiot-platform/src/main/proto/aiot/terminal/v1/demo.proto` | 演示终端 Protobuf |
| `com/aiot/platform/consumer/UplinkConsumer.java` | 三级消费池 |
| `com/aiot/platform/router/ExternalTopicRouter.java` | 对外 Topic 写出 |
| `com/aiot/platform/core/SessionEventConsumer.java` | 连接记录合并 |
| `com/aiot/platform/core/ConnectionRecordMapper.java` + `resources/mapper/ConnectionRecordMapper.xml` | 连接记录 Mapper |
| `com/aiot/platform/core/NodeHeartbeatMonitor.java` | 心跳过期估计离线与对账 |
| `com/aiot/platform/openapi/ConnectionController.java` | `GET /v1/devices/{id}/connections` |

---

### Task 1: 共享迁移模块与产品表

**Files:**
- Create: `aiot-db/pom.xml`
- Create: `aiot-db/src/main/resources/db/migration/V1__device.sql`（从 `aiot-bootstrap` 移入）
- Create: `aiot-db/src/main/resources/db/migration/V2__product_connection.sql`
- Modify: `pom.xml`（增加 `aiot-db`、`aiot-platform` 模块）
- Modify: `aiot-bootstrap/pom.xml`（依赖 `aiot-db`，删除自己的迁移文件）
- Test: `aiot-platform/src/test/java/com/aiot/platform/MigrationTest.java`
- Test: `aiot-platform/src/test/java/com/aiot/platform/SchemaMapper.java` + `aiot-platform/src/test/resources/mapper/SchemaMapper.xml`（只读 `information_schema`）

**Interfaces:**
- Produces 表：`product(product_id PK, name, created_at)`、`product_revision(product_id, revision, payload_format, wire_encoding, frame_max_bytes, plugin_id, matrix_json JSONB, mapping_json JSONB, status, created_at, PK(product_id,revision))`、`connection_record(scope, endpoint_id, connection_id, node_id, boot_id, epoch, connected_at, disconnected_at, disconnect_reason, estimated, PK(endpoint_id,connection_id))`、`session_event_seen(event_id PK, endpoint_id, connection_id, seen_at)`。

- [ ] **Step 1: 写迁移测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/MigrationTest.java
package com.aiot.platform;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest
class MigrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired SchemaMapper schema;

    @Test
    void createsProductAndConnectionSchema() {
        assertEquals(4, schema.countTables(
            java.util.List.of("product", "product_revision", "connection_record", "session_event_seen")));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='MigrationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，模块或迁移不存在。

- [ ] **Step 3: 建模块与迁移**

根 `pom.xml` 增加 `aiot-db`、`aiot-platform` 模块。`aiot-db` 只包含 `src/main/resources/db/migration`，无 Java 代码；`aiot-bootstrap` 与 `aiot-platform` 依赖它，Flyway 扫描 `classpath:db/migration`。把 `aiot-bootstrap` 里的 `V1__device.sql` 移到 `aiot-db`。

`aiot-platform/pom.xml` 增加：

```xml
<dependency>
    <groupId>com.baomidou</groupId>
    <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
    <version>3.5.16</version>
</dependency>
```

`application.yml` 增加：

```yaml
mybatis-plus:
  mapper-locations: classpath:mapper/*.xml
  configuration:
    map-underscore-to-camel-case: true
```

MyBatis-Plus 3.5.3 与 Spring Boot 4/Spring 7 不兼容（`factoryBeanObjectType` 类型错误，已由计划的回退方案验证）。计划固定使用 `mybatis-plus-spring-boot3-starter:3.5.16`，并在 `config/MyBatisConfig.java` 中显式装配 `SqlSessionFactory` 与 `SqlSessionTemplate`，因为 Boot 4 下该 starter 的自动配置不生效；XML mapper 不变。

`V2__product_connection.sql` 使用上面的表定义；`matrix_json`/`mapping_json` 为 `JSONB`。

- [ ] **Step 4: 运行迁移测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='MigrationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，四张表存在。

- [ ] **Step 5: 提交**

```bash
git add pom.xml aiot-db aiot-platform aiot-bootstrap
git commit -m "build: 共享迁移、产品修订与连接记录表"
```

---

### Task 2: 产品修订快照与 Redis 发布

**Files:**
- Create: `com/aiot/platform/core/ProductRevision.java`
- Create: `com/aiot/platform/core/ProductRevisionMapper.java`
- Create: `aiot-platform/src/main/resources/mapper/ProductRevisionMapper.xml`
- Create: `com/aiot/platform/core/ProductSnapshotPublisher.java`
- Test: `aiot-platform/src/test/java/com/aiot/platform/core/ProductRevisionTest.java`

**Interfaces:**
- Produces:
  - `record ProductRevision(String productId, String revision, PayloadFormat format, WireEncoding wireEncoding, int frameMaxBytes, String pluginId, String matrixJson, String mappingJson)`；`enum PayloadFormat { VENDOR_FRAME, PROTOBUF }`、`enum WireEncoding { RAW_BYTES, HEX_TEXT }`。
  - `Optional<ProductRevision> ProductRevisionMapper.find(@Param("productId") String productId, @Param("revision") String revision)`，SQL 在 `ProductRevisionMapper.xml`；`void insertForTest(...)` 只在该 XML 中用于测试夹具。
  - `CompletionStage<Boolean> ProductSnapshotPublisher.publish(ProductRevision)`：`HSET aiot:product:{productId} {revision} {json}`。

- [ ] **Step 1: 写失败测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/core/ProductRevisionTest.java
package com.aiot.platform.core;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest
class ProductRevisionTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired ProductRevisionMapper revisions;

    @Test
    void readsImmutableRevisionSnapshot() {
        revisions.insertForTest("tbox-m1", "T-Box M1", "r3", "VENDOR_FRAME", "HEX_TEXT", 16384, "demo-hex");

        ProductRevision revision = revisions.find("tbox-m1", "r3").orElseThrow();
        assertEquals(ProductRevision.PayloadFormat.VENDOR_FRAME, revision.format());
        assertEquals(ProductRevision.WireEncoding.HEX_TEXT, revision.wireEncoding());
        assertEquals(16384, revision.frameMaxBytes());
        assertTrue(revisions.find("tbox-m1", "r9").isEmpty());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='ProductRevisionTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，类型不存在。

- [ ] **Step 3: 实现快照读取与发布**

`ProductRevisionMapper` 接口 + `ProductRevisionMapper.xml`；`resultMap` 把 `payload_format`/`wire_encoding` 映射为枚举，不写动态 SQL。`ProductSnapshotPublisher` 把快照序列化为 JSON（`Jackson` 或手写稳定字段）写入 Redis Hash `aiot:product:{productId}`，字段为 `revision`；序列化内容只包含解码需要的字段。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='ProductRevisionTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/src/main/java/com/aiot/platform/core aiot-platform/src/test/java/com/aiot/platform/core
git commit -m "feat: 产品修订快照与 Redis 发布"
```

---

### Task 3: 协议插件接口、帧护栏与注册表

**Files:**
- Create: `com/aiot/platform/protocol/ProtocolPlugin.java`
- Create: `com/aiot/platform/protocol/DecodedBatch.java`
- Create: `com/aiot/platform/protocol/PluginRegistry.java`
- Create: `com/aiot/platform/protocol/FrameGuard.java`
- Test: `aiot-platform/src/test/java/com/aiot/platform/protocol/FrameGuardTest.java`

**Interfaces:**
- Produces:
  - `interface ProtocolPlugin { String id(); DecodedBatch decode(byte[] payload, ProductRevision revision); byte[] encode(DownlinkCommand command, ProductRevision revision); Optional<String> extractCorrelation(byte[] payload, ProductRevision revision); }`
  - `record DecodedBatch(String productId, String revision, String[] signalNames, double[] values, boolean[] valid, java.time.Instant[] deviceTimes, int count)`，提供 `int size()`。
  - `PluginRegistry.find(String pluginId): Optional<ProtocolPlugin>`。
  - `FrameGuard.check(int declaredBytes, ProductRevision revision)`：超过 `frameMaxBytes` 抛 `FrameRejectedException`；`byte[] decompressBounded(byte[] compressed, int maxBytes)` 流式解压，超限抛异常。

- [ ] **Step 1: 写失败测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/protocol/FrameGuardTest.java
package com.aiot.platform.protocol;

import com.aiot.platform.core.ProductRevision;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.*;

class FrameGuardTest {

    private final FrameGuard guard = new FrameGuard();

    @Test
    void rejectsOversizedFrameAndOversizedDecompression() throws Exception {
        ProductRevision revision = DemoFixtures.revision(1024);
        assertThrows(FrameRejectedException.class, () -> guard.check(2048, revision));

        byte[] bomb = new byte[64 * 1024];
        Deflater deflater = new Deflater();
        deflater.setInput(bomb);
        deflater.finish();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        while (!deflater.finished()) {
            out.write(buffer, 0, deflater.deflate(buffer));
        }
        deflater.end();

        assertThrows(FrameRejectedException.class, () -> guard.decompressBounded(out.toByteArray(), 1024));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='FrameGuardTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，类型不存在。

- [ ] **Step 3: 实现接口与护栏**

`FrameGuard.decompressBounded` 用 `InflaterInputStream` 与固定大小缓冲区，累计输出超过上限立即抛异常，不一次性读入。`PluginRegistry` 构造时注入所有 `ProtocolPlugin`，按 `id()` 建索引。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='FrameGuardTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/src/main/java/com/aiot/platform/protocol aiot-platform/src/test/java/com/aiot/platform/protocol
git commit -m "feat: 协议插件接口与帧护栏"
```

---

### Task 4: 演示厂商 HEX 插件（表驱动）

**Files:**
- Create: `com/aiot/platform/protocol/demo/DemoHexPlugin.java`
- Create: `com/aiot/platform/protocol/demo/DemoFixtures.java`（测试与插件共用的小矩阵）
- Test: `aiot-platform/src/test/java/com/aiot/platform/protocol/DemoHexPluginTest.java`

**Interfaces:**
- 演示协议（平台自拟，不接在网车辆）：HEX 文本；帧 = `0xA1` 魔数、`version` 1 字节、`type` 1 字节（1 遥测、2 事件、3 指令、4 回复）、`seq` 2 字节大端、`deviceTime` 4 字节大端秒、`count` 1 字节、`count` 条信号（`id` 1 字节、`int32 value` 大端）、`CRC16` 2 字节（CCITT-FALSE，覆盖前面全部字节）。
- `DemoHexPlugin.decode` 返回 `DecodedBatch`；无效码输出 `valid=false`；长度/CRC/魔数非法抛 `FrameRejectedException`。
- `DemoFixtures`（测试夹具，位于 `src/test/java/com/aiot/platform/protocol/DemoFixtures.java`）：`static ProductRevision revision(int maxBytes)`、`static String hex(byte[] bytes)`、`static byte[] telemetry(int seq, Instant deviceTime, int[] ids, int[] rawValues)`。
- 小矩阵（`DemoFixtures`）：`1 -> pack.soc`（倍率 0.1，偏移 0，无效码 0xFFFF）、`2 -> pack.voltage`（倍率 0.01，偏移 0）、`3 -> pack.temperature`（倍率 1，偏移 -40，无效码 0x7FFFFFFF）。

- [ ] **Step 1: 写失败测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/protocol/DemoHexPluginTest.java
package com.aiot.platform.protocol;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import static org.junit.jupiter.api.Assertions.*;

class DemoHexPluginTest {

    private final DemoHexPlugin plugin = new DemoHexPlugin();

    @Test
    void decodesTelemetryWithScaleOffsetAndInvalidCode() {
        byte[] frame = DemoFixtures.telemetry(7, Instant.parse("2026-12-19T00:00:00Z"),
            new int[]{1, 2, 3}, new int[]{523, 40012, 0x7FFFFFFF});
        DecodedBatch batch = plugin.decode(DemoFixtures.hex(frame), DemoFixtures.revision(1024));

        assertEquals(3, batch.size());
        assertEquals("pack.soc", batch.signalNames()[0]);
        assertEquals(52.3, batch.values()[0], 0.0001);
        assertTrue(batch.valid()[0]);
        assertEquals(400.12, batch.values()[1], 0.0001);
        assertFalse(batch.valid()[2]);
    }

    @Test
    void rejectsBadCrcAndOddHex() {
        byte[] frame = DemoFixtures.telemetry(7, Instant.now(), new int[]{1}, new int[]{1});
        frame[frame.length - 1] ^= 0x01;
        assertThrows(FrameRejectedException.class, () -> plugin.decode(DemoFixtures.hex(frame), DemoFixtures.revision(1024)));
        assertThrows(FrameRejectedException.class, () -> plugin.decode("ABC", DemoFixtures.revision(1024)));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='DemoHexPluginTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，插件不存在。

- [ ] **Step 3: 实现表驱动插件**

`DemoHexPlugin` 把 HEX 还原成字节，校验魔数、版本、长度与 CRC；按小矩阵把每条信号换算成物理值，遇到无效码写 `valid=false`；记录时间使用帧内设备时间，只读矩阵，不创建逐信号对象。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='DemoHexPluginTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/src/main/java/com/aiot/platform/protocol/demo aiot-platform/src/test/java/com/aiot/platform/protocol
git commit -m "feat: 演示厂商 HEX 插件"
```

---

### Task 5: 演示 Protobuf 插件

**Files:**
- Create: `aiot-platform/src/main/proto/aiot/terminal/v1/demo.proto`
- Create: `com/aiot/platform/protocol/demo/DemoProtobufPlugin.java`
- Modify: `aiot-platform/pom.xml`（protobuf 插件）
- Test: `aiot-platform/src/test/java/com/aiot/platform/protocol/DemoProtobufPluginTest.java`

**Interfaces:**
- `demo.proto`（`option java_package = "com.aiot.terminal.v1"; option java_multiple_files = true;`）：
  - `Header { uint32 protocol_version=1; bytes message_id=2; int64 device_time_ms=3; }`
  - `Telemetry { Header header=1; repeated Signal signals=2; }`，`Signal { string name=1; double value=2; bool valid=3; }`
  - `Event { Header header=1; string type=2; bytes payload=3; }`
  - `Command { Header header=1; string action=2; bytes params=3; int64 expires_at_ms=4; }`
  - `Reply { Header header=1; bytes reply_to=2; bool success=3; string message=4; }`
- `DemoProtobufPlugin.decode` 按消息类型解析 Telemetry/Event，返回 `DecodedBatch`；未知版本进死信。

- [ ] **Step 1: 写失败测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/protocol/DemoProtobufPluginTest.java
package com.aiot.platform.protocol;

import com.aiot.terminal.v1.Demo;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DemoProtobufPluginTest {

    @Test
    void decodesProtobufTelemetry() {
        byte[] payload = Demo.Telemetry.newBuilder()
            .setHeader(Demo.Header.newBuilder().setProtocolVersion(1)
                .setMessageId(com.google.protobuf.ByteString.copyFrom(new byte[16]))
                .setDeviceTimeMs(1_797_000_000_000L))
            .addSignals(Demo.Signal.newBuilder().setName("pack.soc").setValue(52.3).setValid(true))
            .build().toByteArray();

        DecodedBatch batch = new DemoProtobufPlugin().decode(payload, DemoFixtures.revision(1024));
        assertEquals(1, batch.size());
        assertEquals("pack.soc", batch.signalNames()[0]);
        assertEquals(52.3, batch.values()[0], 0.0001);
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='DemoProtobufPluginTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，proto 或插件不存在。

- [ ] **Step 3: 实现 proto 与插件**

在 `aiot-platform/pom.xml` 配置 `protobuf-maven-plugin`（与契约模块相同，但不生成 gRPC）。`DemoProtobufPlugin` 按 `Telemetry.parseFrom` 解析；`Event` 转成事件批次；解析失败抛 `FrameRejectedException`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='DemoProtobufPluginTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/pom.xml aiot-platform/src/main/proto aiot-platform/src/main/java/com/aiot/platform/protocol/demo aiot-platform/src/test/java/com/aiot/platform/protocol
git commit -m "feat: 演示 Protobuf 插件"
```

---

### Task 6: 三级上行消费池与对外 Topic

**Files:**
- Create: `com/aiot/platform/consumer/UplinkConsumer.java`
- Create: `com/aiot/platform/router/ExternalTopicRouter.java`
- Create: `com/aiot/platform/config/PlatformProperties.java`
- Test: `aiot-platform/src/test/java/com/aiot/platform/consumer/UplinkConsumerTest.java`

**Interfaces:**
- Kafka 记录头：`kind=uplink`、`eventId`、`connectionId`、`productId`、`productRevision`、`mqttTopic`、`epoch`、`rxSeq`、`qos`。
- `ExternalTopicRouter.route(String productId, String endpointId, DecodedBatch batch): CompletionStage<Void>`：写 `aiot.uplink.{productId}.v1`，键 `scope:endpointId`。
- 对外批次消息 `aiot-platform/src/main/proto/aiot/platform/v1/signal_batch.proto`：`SignalBatch { string scope=1; string endpoint_id=2; string product_id=3; string product_revision=4; int64 device_time_ms=5; repeated Signal signals=6; }`，`Signal { string name=1; double value=2; bool valid=3; }`。
- `UplinkConsumer` 为 `control`、`telemetry`、`history` 各建独立 `KafkaConsumer` 与线程，互不阻塞。

- [ ] **Step 1: 写失败测试（Testcontainers Kafka）**

创建 `UplinkConsumerTest`（`@Testcontainers` + `KafkaContainer`），包含两个测试：

- `decodesTelemetryIntoProductExternalTopic`：生产一条 `aiot.ingress.telemetry.v1` 记录（头部 `kind=uplink`、`productId=tbox-m1`、`productRevision=r3`），值为 `DemoFixtures.telemetry(...)` 的 HEX 字节；启动消费者后从 `aiot.uplink.tbox-m1.v1` 消费一条 `SignalBatch`，断言 `signals[0].name="pack.soc"` 且 `value≈52.3`。
- `telemetryIsProcessedWhileControlIsBacklogged`：先暂停 `control` 消费循环，再生产 `telemetry`，断言 `aiot.uplink.tbox-m1.v1` 仍收到记录（不等待 `ONLINE`）。

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='UplinkConsumerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，消费者不存在。

- [ ] **Step 3: 实现消费与写出**

每个级别一个 `ConsumerLoop`：`poll` → 按记录头找 `ProductRevision` → `FrameGuard` → `PluginRegistry` → `ExternalTopicRouter` → 手动提交偏移。快照缺失/解码失败写 `aiot.ingress.dlq.v1`，带原因和插件版本。输出 Topic 的值为紧凑 Protobuf 或 JSON（本计划选 Protobuf，`DecodedBatch` 对外消息定义在 `aiot-platform` 内）。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='UplinkConsumerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/src/main/java/com/aiot/platform/consumer aiot-platform/src/main/java/com/aiot/platform/router aiot-platform/src/main/java/com/aiot/platform/config aiot-platform/src/test/java/com/aiot/platform/consumer
git commit -m "feat: 三级上行消费池与对外 Topic"
```

---

### Task 7: 会话事件合并与连接记录

**Files:**
- Create: `com/aiot/platform/core/SessionEventConsumer.java`
- Create: `com/aiot/platform/core/ConnectionRecordMapper.java`
- Create: `com/aiot/platform/core/SessionEventSeenMapper.java`
- Create: `aiot-platform/src/main/resources/mapper/ConnectionRecordMapper.xml`
- Create: `aiot-platform/src/main/resources/mapper/SessionEventSeenMapper.xml`
- Create: `com/aiot/platform/core/NodeHeartbeatMonitor.java`
- Create: `com/aiot/platform/openapi/ConnectionController.java`
- Test: `aiot-platform/src/test/java/com/aiot/platform/core/SessionEventMergeTest.java`

**Interfaces:**
- 会话事件来自 `aiot.ingress.control.v1`，`kind=session`，值为 `SessionEvent`。
- `ConnectionRecordMapper.merge(SessionEvent)`：XML 中实现 `INSERT ... ON CONFLICT`，按 `eventId` 去重、按 `connectionId` 合并；离线先到时先占位，真实时间优先于估计时间。`SessionEventSeenMapper` 负责 `session_event_seen` 去重。
- `NodeHeartbeatMonitor.sweep()`：扫描 Redis `aiot:node:{nodeId}:hb`，心跳缺失的节点/启动实例把未闭合连接标记为 `estimated=true` 并在心跳过期时间关闭。
- `GET /v1/devices/{id}/connections` 倒序返回连接记录。

- [ ] **Step 1: 写失败测试**

```java
// aiot-platform/src/test/java/com/aiot/platform/core/SessionEventMergeTest.java
// 使用 Testcontainers PostgreSQL + Valkey，包含三个测试：
// - offlineBeforeOnlineDoesNotCloseTheConnection：先 OFFLINE 后 ONLINE，记录仍 OPEN；真实 OFFILNE 后到才关闭。
// - duplicateEventIdIsMergedOnce：同一 SessionEvent 投递两次，connection_record 只有一行，session_event_seen 只有一行。
// - missingNodeHeartbeatMarksEstimatedOffline：写入 OPEN 记录后删除 Redis 心跳，sweep() 后记录 estimated=true 且 disconnected_at 非空。
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='SessionEventMergeTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，类型不存在。

- [ ] **Step 3: 实现合并、对账与查询**

`ConnectionRecordMapper.xml` 用 `INSERT ... ON CONFLICT` upsert，`session_event_seen` 用主键冲突去重；`ONLINE` 后到更新 connected_at，真实 OFFLINE 覆盖 estimated，`estimated` 先到不覆盖真实。`NodeHeartbeatMonitor` 按 `syncInterval` 调度。控制器只通过 Mapper 读 PostgreSQL。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='SessionEventMergeTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-platform/src/main/java/com/aiot/platform/core aiot-platform/src/main/java/com/aiot/platform/openapi aiot-platform/src/test/java/com/aiot/platform/core
git commit -m "feat: 会话事件合并与连接记录查询"
```

---

### Task 8: 版本重放、死信与运行手册

**Files:**
- Modify: `com/aiot/platform/consumer/UplinkConsumer.java`（按记录头版本、缺快照进死信）
- Create: `docs/ops/platform-runbook.md`
- Test: `aiot-platform/src/test/java/com/aiot/platform/consumer/RevisionReplayTest.java`

**Interfaces:**
- 发布修订 B 后，重放带 `productRevision=A` 的原帧仍按 A 解码；缺少 A 快照时进死信，不回退 B。
- 死信记录带原因（`UNKNOWN_REVISION`、`FRAME_REJECTED`、`DECODE_FAILED`）和插件版本。

- [ ] **Step 1: 写失败测试**

在 `RevisionReplayTest` 中插入修订 A 与 B 的快照（矩阵不同），生产带 `productRevision=A` 的记录，断言按 A 解码；删除 A 快照后重放，断言死信 Topic 收到且无对外输出。

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-platform -am test -Dtest='RevisionReplayTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，行为未实现。

- [ ] **Step 3: 实现版本绑定与死信**

消费者只读记录头版本；`ProductRevisionMapper.find` 为空时写死信 `reason=UNKNOWN_REVISION`；解码异常写 `reason=DECODE_FAILED`；帧护栏异常写 `FRAME_REJECTED`。成功写出后才提交偏移。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-platform -am test -Dtest='RevisionReplayTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 运行手册与提交**

`docs/ops/platform-runbook.md`：消费者组、三级 Topic、对外 Topic、死信 Topic、产品修订快照发布、连接记录查询、指标与就绪探针。

```bash
git add aiot-platform/src docs/ops/platform-runbook.md
git commit -m "feat: 版本重放、死信与平台运行手册"
```

---

## 完成标准与交接

- [ ] 全量 `mvn test` 通过：`aiot-common`、`aiot-contract`、`aiot-broker`、`aiot-bootstrap`、`aiot-platform`。
- [ ] 三级接入 Topic 各用独立消费池；`control` 延迟时 `telemetry` 仍可解码写出。
- [ ] 两种演示协议插件各至少一条上行解码；坏帧、超长帧、解压膨胀进死信。
- [ ] 记录头 `productRevision` 决定解码快照；旧修订重放仍按旧快照解，缺快照进死信。
- [ ] 会话事件按 `eventId` 去重、按 `connectionId` 合并；心跳过期标记估计离线；查询接口可用。
- [ ] 运行手册记录消费者组、Topic、死信与快照发布。

## 与规格的对应

| 规格 | 计划任务 |
| --- | --- |
| 2.3 产品与不可变修订 | Task 1、2 |
| 3.3 四个进程内模块 | Task 1、6、7 |
| 4.1 两种载荷格式与插件 | Task 3、4、5 |
| 4.2 大包护栏 | Task 3 |
| 5.2 第 6 条（消费、死信、偏移） | Task 6、8 |
| 7.1 跨 Topic 顺序边界 | Task 6、7 |
| 8.3 连接记录 | Task 7 |