# AIoT Phase 1 最小技术 PoC 与 `aiot-broker` 单节点内核实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立 AIoT 纯 Java 25 多模块 Maven 骨架，完成最小技术 PoC 与单节点 `aiot-broker` 核心链路（Netty 4.2 + Apache Pekko Typed 2.0 + UUIDv7 + 上行三级分流 + 有序 PUBACK 屏障 + 本地 MQTT 校时快路径 + 防压缩炸弹护栏 + 非阻塞日志与 Linux/JVM 调优基线）。

**Architecture:** 本计划对应 [V1.2 架构设计](../specs/2026-12-17-aiot-architecture-design.md) 第 8 节的「门槛 2：最小技术 PoC」与单节点协议内核基线。`aiot-common` 承载无外部依赖的 UUIDv7 标识、不可变接入模型与流式解压护栏；`aiot-broker` 通过 Netty 4.2（Linux 优先 Epoll、自适应接收缓冲、池化内存与零阻塞 `EventLoop`）将不可变字节载荷交给 Pekko Typed `SessionActor`，再经有界异步生产者按优先级写入 Kafka 并在确认前缀连续时放行 `PUBACK`。Broker 集群化（Redis 会话目录、JWT 验签、连接抢占）、`aiot-bootstrap` 与 `aiot-platform`（厂商私有解码与七项 P0 设备运维）拆分为独立后续计划，避免单计划膨胀。

**Tech Stack:** Java 25 LTS、Maven 3.9+、Spring Boot `4.0.10`、Netty `4.2.22.Final`、Apache Pekko Typed `2.0.0`（Scala 2.13 目标）、Apache Kafka Clients `4.4.0`、`uuid-creator` `6.1.1`、Logback（`neverBlock=true`）、JUnit 5。

## Global Constraints

- 纯 Java 25 技术栈，不引入跨语言异构抽象；不包含可视化规则编排、设备模拟器、远程运维隧道。
- 全局消息 ID（`eventId` / `messageId` / `traceId` / `deliveryId`）统一使用本地生成的 UUIDv7（RFC 9562）；`Packet ID`（`1..65535`）与 `rxSeq` 仅由 `SessionActor` 本地串行维护。
- Netty `EventLoop` 绝对零阻塞：严禁在 Handler 内写库、同步调用 Kafka、做业务解码或阻塞写日志；异步日志队列满必须丢弃而非阻塞（Logback `neverBlock=true`）。
- 严格遵循 `ByteBuf` 引用计数契约：跨入 `SessionActor` 邮箱前复制独占 `byte[]` 并释放入站 `MqttPublishMessage`，压测与测试默认开启 `-Dio.netty.leakDetection.level=PARANOID`。
- 上行优先级分流在 Kafka 首写前完成：`aiot.ingress.control.v1`（P0 回执/控制）、`aiot.ingress.telemetry.v1`（P1 实时）、`aiot.ingress.history.v1`（P2 补传）；MQTT 四时间戳校时走 QoS 0 由 Broker 本地直回，旁路 Kafka。
- 同一连接的 QoS 1 `PUBACK` 必须严格按收到 `PUBLISH` 的 `rxSeq` 顺序放行，缺口未补齐前禁止跳号确认。
- 终端 `KeepAlive` 由服务端强制校验上下界（默认 `30s..300s`），防止过短引发蜂窝信令风暴或过长导致运营商 NAT 断连与长周期定时对象驻留老年代。
- 前置环境要求：执行机器需安装 OpenJDK 25 LTS 与 Maven 3.9+（若本地尚无，先安装后再执行各 Task 的 `mvn test`）。

---

## 模块与文件清单

```text
pom.xml                                                                  # 根聚合 POM 与 BOM 版本锁
aiot-common/pom.xml
aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java            # 本地 UUIDv7 生成器
aiot-common/src/main/java/com/aiot/common/codec/BoundedDecompressor.java # 流式有界解压（防 zip bomb）
aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java     # P0/P1/P2 优先级与 Kafka 主题映射
aiot-common/src/main/java/com/aiot/common/model/SessionKey.java          # scope + clientId 不可变会话键
aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java     # 不可变上行原帧接入事件
aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java
aiot-common/src/test/java/com/aiot/common/codec/BoundedDecompressorTest.java
aiot-broker/pom.xml
aiot-broker/src/main/resources/logback-spring.xml                        # 非阻塞异步日志（neverBlock=true）
aiot-broker/src/main/resources/application.conf                          # Pekko Typed 2.0 调度与邮箱配置
aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java  # Epoll/NIO、自适应缓冲、水位、KeepAlive 上下界
aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java # 首写前 P0/P1/P2 分流器
aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java       # 上行持久写入抽象
aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java  # Kafka 幂等生产者（acks=all）
aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java      # rxSeq 连续前缀 PUBACK 屏障
aiot-broker/src/main/java/com/aiot/broker/session/PacketIdAllocator.java      # 1..65535 包号分配与回收
aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java           # Pekko Typed 会话状态机
aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java      # Pekko Typed 根监管器（非阻塞创建与路由会话）
aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java  # Broker 本地 QoS 0 校时快路径
aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java# Netty 入站校验、复制释放与 CLOSE_WAIT 防护
aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java     # Netty 4.2 Epoll/NIO 启动器
aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
aiot-broker/src/test/java/com/aiot/broker/session/PacketIdAllocatorTest.java
aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerPocTest.java
docs/ops/linux-jvm-tuning-baseline.md                                    # Linux nofile/TCP/RPS 与 Java 25 ZGC 基线
```

---

### Task 1: 建立根 Maven 多模块工程与依赖矩阵（BOM）

**Files:**
- Create: `pom.xml`
- Create: `aiot-common/pom.xml`
- Create: `aiot-broker/pom.xml`

**Interfaces:**
- Consumes: 无
- Produces: 可解析的 Java 25 + Spring Boot `4.0.10` + Netty `4.2.22.Final` + Apache Pekko `2.0.0` + Kafka Clients `4.4.0` + `uuid-creator` `6.1.1` 多模块 Maven 构建基线

- [ ] **Step 1: 创建根 `pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>4.0.10</version>
        <relativePath/>
    </parent>

    <groupId>com.aiot</groupId>
    <artifactId>aiot-parent</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>aiot-common</module>
        <module>aiot-broker</module>
    </modules>

    <properties>
        <java.version>25</java.version>
        <maven.compiler.release>25</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <scala.binary.version>2.13</scala.binary.version>
        <netty.version>4.2.22.Final</netty.version>
        <pekko.version>2.0.0</pekko.version>
        <kafka.version>4.4.0</kafka.version>
        <uuid-creator.version>6.1.1</uuid-creator.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.netty</groupId>
                <artifactId>netty-bom</artifactId>
                <version>${netty.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>org.apache.pekko</groupId>
                <artifactId>pekko-bom_${scala.binary.version}</artifactId>
                <version>${pekko.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>org.apache.kafka</groupId>
                <artifactId>kafka-clients</artifactId>
                <version>${kafka.version}</version>
            </dependency>
            <dependency>
                <groupId>com.github.f4b6a3</groupId>
                <artifactId>uuid-creator</artifactId>
                <version>${uuid-creator.version}</version>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <build>
        <pluginManagement>
            <plugins>
                <plugin>
                    <groupId>org.apache.maven.plugins</groupId>
                    <artifactId>maven-surefire-plugin</artifactId>
                    <configuration>
                        <argLine>-Dio.netty.leakDetection.level=PARANOID -XX:+UseZGC</argLine>
                    </configuration>
                </plugin>
            </plugins>
        </pluginManagement>
    </build>
</project>
```

- [ ] **Step 2: 创建 `aiot-common/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>com.aiot</groupId>
        <artifactId>aiot-parent</artifactId>
        <version>0.1.0-SNAPSHOT</version>
    </parent>

    <artifactId>aiot-common</artifactId>

    <dependencies>
        <dependency>
            <groupId>com.github.f4b6a3</groupId>
            <artifactId>uuid-creator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 3: 创建 `aiot-broker/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>com.aiot</groupId>
        <artifactId>aiot-parent</artifactId>
        <version>0.1.0-SNAPSHOT</version>
    </parent>

    <artifactId>aiot-broker</artifactId>

    <dependencies>
        <dependency>
            <groupId>com.aiot</groupId>
            <artifactId>aiot-common</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter</artifactId>
        </dependency>
        <dependency>
            <groupId>io.netty</groupId>
            <artifactId>netty-codec-mqtt</artifactId>
        </dependency>
        <dependency>
            <groupId>io.netty</groupId>
            <artifactId>netty-handler</artifactId>
        </dependency>
        <!-- netty-bom 把带 classifier 的原生包定为 runtime 作用域，Epoll 类需单独以 compile 引入 -->
        <dependency>
            <groupId>io.netty</groupId>
            <artifactId>netty-transport-classes-epoll</artifactId>
        </dependency>
        <dependency>
            <groupId>io.netty</groupId>
            <artifactId>netty-transport-native-epoll</artifactId>
            <classifier>linux-x86_64</classifier>
        </dependency>
        <dependency>
            <groupId>org.apache.pekko</groupId>
            <artifactId>pekko-actor-typed_${scala.binary.version}</artifactId>
        </dependency>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
        </dependency>
        <dependency>
            <groupId>org.apache.pekko</groupId>
            <artifactId>pekko-actor-testkit-typed_${scala.binary.version}</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 4: 验证依赖树与 JDK 25 编译环境**

Run: `mvn -q package -DskipTests`
Expected: 退出码 `0`，无未解析的 BOM 或版本冲突（此时模块为空，只验证依赖解析与 JDK 25 工具链；`aiot-broker` 依赖同一 reactor 内的 `aiot-common`，不能用 `validate dependency:resolve`）。

- [ ] **Step 5: 提交**

```bash
git add pom.xml aiot-common/pom.xml aiot-broker/pom.xml
git commit -m "build: initialize Java 25 multi-module Maven skeleton with Netty 4.2 and Pekko 2.0 BOMs"
```

---

### Task 2: `aiot-common` UUIDv7 标识生成、不可变模型与防压缩炸弹护栏

**Files:**
- Create: `aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java`
- Create: `aiot-common/src/main/java/com/aiot/common/codec/BoundedDecompressor.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/SessionKey.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java`
- Test: `aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java`
- Test: `aiot-common/src/test/java/com/aiot/common/codec/BoundedDecompressorTest.java`

**Interfaces:**
- Consumes: `com.github.f4b6a3.uuid.UuidCreator`
- Produces:
  - `IdGenerator.nextUuidV7() -> UUID`、`IdGenerator.toBytes(UUID) -> byte[]`、`IdGenerator.fromBytes(byte[]) -> UUID`
  - `BoundedDecompressor.gunzipBounded(byte[] compressed, int maxOutputBytes) -> byte[]`
  - `IngressPriority`（`CONTROL` / `TELEMETRY` / `HISTORY` 含 `topicName()`）
  - `SessionKey(String scope, String clientId)` 含 `canonicalKey()`
  - `RawIngressEvent` record

- [ ] **Step 1: 编写失败的单元测试 `IdGeneratorTest` 与 `BoundedDecompressorTest`**

```java
// aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java
package com.aiot.common.id;

import org.junit.jupiter.api.Test;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class IdGeneratorTest {

    @Test
    void generatesMonotonicUuidV7AndRoundTrips16Bytes() {
        UUID first = IdGenerator.nextUuidV7();
        UUID second = IdGenerator.nextUuidV7();

        assertEquals(7, first.version());
        assertEquals(7, second.version());
        assertTrue(first.compareTo(second) < 0);

        byte[] raw = IdGenerator.toBytes(first);
        assertEquals(16, raw.length);
        assertEquals(first, IdGenerator.fromBytes(raw));
    }
}
```

```java
// aiot-common/src/test/java/com/aiot/common/codec/BoundedDecompressorTest.java
package com.aiot.common.codec;

import org.junit.jupiter.api.Test;
import java.io.ByteArrayOutputStream;
import java.util.zip.GZIPOutputStream;
import static org.junit.jupiter.api.Assertions.*;

class BoundedDecompressorTest {

    @Test
    void decompressesValidPayloadWithinLimit() throws Exception {
        byte[] original = new byte[4096];
        for (int i = 0; i < original.length; i++) {
            original[i] = (byte) (i % 127);
        }
        byte[] compressed = gzip(original);

        byte[] result = BoundedDecompressor.gunzipBounded(compressed, 8192);
        assertArrayEquals(original, result);
    }

    @Test
    void rejectsZipBombExceedingMaxOutputBytes() throws Exception {
        byte[] bomb = new byte[128 * 1024]; // 128 KiB zeros compress to < 300 bytes
        byte[] compressed = gzip(bomb);

        assertThrows(
            BoundedDecompressor.DecompressionLimitExceededException.class,
            () -> BoundedDecompressor.gunzipBounded(compressed, 16 * 1024)
        );
    }

    private static byte[] gzip(byte[] data) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(out)) {
            gz.write(data);
        }
        return out.toByteArray();
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl aiot-common test`
Expected: FAIL（类 `IdGenerator` 与 `BoundedDecompressor` 尚未定义）。

- [ ] **Step 3: 实现 `IdGenerator`、`BoundedDecompressor` 与核心不可变模型**

```java
// aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java
package com.aiot.common.id;

import com.github.f4b6a3.uuid.UuidCreator;
import java.nio.ByteBuffer;
import java.util.UUID;

public final class IdGenerator {

    private IdGenerator() {}

    public static UUID nextUuidV7() {
        return UuidCreator.getTimeOrderedEpochPlus1();
    }

    public static byte[] toBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    public static UUID fromBytes(byte[] bytes) {
        if (bytes == null || bytes.length != 16) {
            throw new IllegalArgumentException("UUID bytes must be exactly 16 bytes");
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        return new UUID(buf.getLong(), buf.getLong());
    }
}
```

```java
// aiot-common/src/main/java/com/aiot/common/codec/BoundedDecompressor.java
package com.aiot.common.codec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPInputStream;

public final class BoundedDecompressor {

    private static final int CHUNK_SIZE = 4096;

    private BoundedDecompressor() {}

    public static byte[] gunzipBounded(byte[] compressed, int maxOutputBytes) throws IOException {
        if (maxOutputBytes <= 0) {
            throw new IllegalArgumentException("maxOutputBytes must be positive");
        }
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(compressed));
             ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(compressed.length * 4, maxOutputBytes))) {
            byte[] buffer = new byte[CHUNK_SIZE];
            int total = 0;
            int read;
            while ((read = in.read(buffer)) != -1) {
                total += read;
                if (total > maxOutputBytes) {
                    throw new DecompressionLimitExceededException(
                        "Decompressed payload exceeded limit of " + maxOutputBytes + " bytes"
                    );
                }
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        }
    }

    public static final class DecompressionLimitExceededException extends RuntimeException {
        public DecompressionLimitExceededException(String message) {
            super(message);
        }
    }
}
```

```java
// aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java
package com.aiot.common.model;

public enum IngressPriority {
    CONTROL("aiot.ingress.control.v1"),
    TELEMETRY("aiot.ingress.telemetry.v1"),
    HISTORY("aiot.ingress.history.v1");

    private final String kafkaTopic;

    IngressPriority(String kafkaTopic) {
        this.kafkaTopic = kafkaTopic;
    }

    public String topicName() {
        return kafkaTopic;
    }
}
```

```java
// aiot-common/src/main/java/com/aiot/common/model/SessionKey.java
package com.aiot.common.model;

import java.util.Objects;

public record SessionKey(String scope, String clientId) {
    public SessionKey {
        Objects.requireNonNull(scope, "scope must not be null");
        Objects.requireNonNull(clientId, "clientId must not be null");
        if (scope.isBlank() || clientId.isBlank()) {
            throw new IllegalArgumentException("scope and clientId must not be blank");
        }
    }

    public String canonicalKey() {
        return scope + ":" + clientId;
    }
}
```

```java
// aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java
package com.aiot.common.model;

import java.time.Instant;
import java.util.UUID;

public record RawIngressEvent(
    UUID eventId,
    String scope,
    String tenantId,
    String endpointId,
    UUID sessionId,
    long epoch,
    long rxSeq,
    IngressPriority priority,
    String mqttTopic,
    int qos,
    boolean dup,
    boolean retain,
    Integer packetId,
    Instant receivedAtUtc,
    byte[] payload
) {
    public String partitionKey() {
        return scope + ":" + tenantId + ":" + endpointId;
    }
}
```

- [ ] **Step 4: 运行测试验证通过**

Run: `mvn -pl aiot-common test`
Expected: PASS（`IdGeneratorTest` 与 `BoundedDecompressorTest` 全部通过）。

- [ ] **Step 5: 提交**

```bash
git add aiot-common/src
git commit -m "feat(common): add UUIDv7 generator, bounded decompressor, and immutable ingress models"
```

---

### Task 3: 有序 PUBACK 屏障、Packet ID 分配器与上行三级分流器

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/PacketIdAllocator.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/PacketIdAllocatorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java`

**Interfaces:**
- Consumes: `com.aiot.common.model.IngressPriority`
- Produces:
  - `OrderedAckTracker.register(int packetId) -> long rxSeq`、`OrderedAckTracker.markPersisted(long rxSeq) -> List<Integer>`、`OrderedAckTracker.inFlightCount() -> int`
  - `PacketIdAllocator.allocate() -> int`、`PacketIdAllocator.release(int packetId) -> void`
  - `IngressTopicClassifier.classify(String mqttTopic) -> IngressPriority`

- [ ] **Step 1: 编写失败的单元测试**

```java
// aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
package com.aiot.broker.session;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OrderedAckTrackerTest {

    @Test
    void releasesPubacksStrictlyInReceiveOrderNotPacketIdOrder() {
        OrderedAckTracker tracker = new OrderedAckTracker(8);
        long s1 = tracker.register(41);
        long s2 = tracker.register(7);
        long s3 = tracker.register(25);

        assertEquals(List.of(), tracker.markPersisted(s2));
        assertEquals(List.of(), tracker.markPersisted(s3));
        assertEquals(List.of(41, 7, 25), tracker.markPersisted(s1));
        assertEquals(0, tracker.inFlightCount());
    }

    @Test
    void rejectsWhenInFlightWindowIsFull() {
        OrderedAckTracker tracker = new OrderedAckTracker(1);
        tracker.register(10);
        assertThrows(IllegalStateException.class, () -> tracker.register(11));
    }
}
```

```java
// aiot-broker/src/test/java/com/aiot/broker/session/PacketIdAllocatorTest.java
package com.aiot.broker.session;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PacketIdAllocatorTest {

    @Test
    void allocatesSequentialNonZeroIdsAndReusesReleased() {
        PacketIdAllocator allocator = new PacketIdAllocator();
        int id1 = allocator.allocate();
        int id2 = allocator.allocate();
        assertEquals(1, id1);
        assertEquals(2, id2);
        allocator.release(id1);
        assertTrue(allocator.isAvailable(id1));
    }
}
```

```java
// aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class IngressTopicClassifierTest {

    @Test
    void routesOnlyRepliesAndReceiptsToHighPriorityChannel() {
        IngressTopicClassifier classifier = new IngressTopicClassifier();
        assertEquals(IngressPriority.CONTROL, classifier.classify("aiot/v1/prod/tbox-01/up/reply"));
        assertEquals(IngressPriority.HISTORY, classifier.classify("aiot/v1/prod/tbox-01/up/history"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/telemetry"));
        // 普通设备事件属于 P1，不得挤占 P0 回执通道（架构设计 4.1 节）
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/event"));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest=OrderedAckTrackerTest,PacketIdAllocatorTest,IngressTopicClassifierTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL（类尚未定义）。

- [ ] **Step 3: 编写实现类**

```java
// aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java
package com.aiot.broker.session;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class OrderedAckTracker {

    private final int maxInFlight;
    private long nextRxSeq = 1L;
    private long nextAckSeq = 1L;
    private final Map<Long, Integer> pendingPacketIds = new HashMap<>();
    private final Map<Long, Boolean> completed = new HashMap<>();

    public OrderedAckTracker(int maxInFlight) {
        if (maxInFlight <= 0) {
            throw new IllegalArgumentException("maxInFlight must be positive");
        }
        this.maxInFlight = maxInFlight;
    }

    public long register(int packetId) {
        if (pendingPacketIds.size() >= maxInFlight) {
            throw new IllegalStateException("In-flight QoS 1 window full: " + maxInFlight);
        }
        long seq = nextRxSeq++;
        pendingPacketIds.put(seq, packetId);
        return seq;
    }

    public List<Integer> markPersisted(long rxSeq) {
        if (!pendingPacketIds.containsKey(rxSeq)) {
            return List.of();
        }
        completed.put(rxSeq, Boolean.TRUE);
        List<Integer> ready = new ArrayList<>();
        while (Boolean.TRUE.equals(completed.get(nextAckSeq))) {
            completed.remove(nextAckSeq);
            Integer packetId = pendingPacketIds.remove(nextAckSeq);
            if (packetId != null) {
                ready.add(packetId);
            }
            nextAckSeq++;
        }
        return ready;
    }

    public int inFlightCount() {
        return pendingPacketIds.size();
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/session/PacketIdAllocator.java
package com.aiot.broker.session;

import java.util.BitSet;

public final class PacketIdAllocator {

    private static final int MAX_PACKET_ID = 65535;
    private final BitSet inUse = new BitSet(MAX_PACKET_ID + 1);
    private int cursor = 1;

    public int allocate() {
        for (int tried = 0; tried < MAX_PACKET_ID; tried++) {
            int candidate = cursor;
            cursor = (cursor == MAX_PACKET_ID) ? 1 : cursor + 1;
            if (!inUse.get(candidate)) {
                inUse.set(candidate);
                return candidate;
            }
        }
        throw new IllegalStateException("All 65535 MQTT packet IDs are in use");
    }

    public void release(int packetId) {
        if (packetId >= 1 && packetId <= MAX_PACKET_ID) {
            inUse.clear(packetId);
        }
    }

    public boolean isAvailable(int packetId) {
        return packetId >= 1 && packetId <= MAX_PACKET_ID && !inUse.get(packetId);
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;

public final class IngressTopicClassifier {

    public IngressPriority classify(String mqttTopic) {
        if (mqttTopic == null || mqttTopic.isBlank()) {
            return IngressPriority.TELEMETRY;
        }
        if (mqttTopic.endsWith("/up/reply")
            || mqttTopic.endsWith("/up/ota")
            || mqttTopic.endsWith("/up/config")) {
            return IngressPriority.CONTROL;
        }
        if (mqttTopic.endsWith("/up/history")) {
            return IngressPriority.HISTORY;
        }
        return IngressPriority.TELEMETRY;
    }
}
```

- [ ] **Step 4: 运行测试验证通过**

Run: `mvn -pl aiot-broker -am test -Dtest=OrderedAckTrackerTest,PacketIdAllocatorTest,IngressTopicClassifierTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): add ordered PUBACK barrier, packet ID allocator, and topic priority classifier"
```

---

### Task 4: Pekko Typed 2.0 `SessionActor`、`SessionSupervisor` 与 Kafka 首写发布抽象

**Files:**
- Create: `aiot-broker/src/main/resources/application.conf`
- Create: `aiot-broker/src/main/resources/logback-spring.xml`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java`

**Interfaces:**
- Consumes: `IdGenerator`、`RawIngressEvent`、`SessionKey`、`OrderedAckTracker`、`IngressTopicClassifier`
- Produces:
  - `IngressPublisher.publish(RawIngressEvent event) -> CompletableFuture<PublishReceipt>`
  - `SessionActor.create(SessionKey key, String tenantId, String endpointId, long epoch, IngressPublisher publisher, OutboundFrameSink sink, int maxInFlight) -> Behavior<SessionActor.Command>`
  - `SessionSupervisor.create(IngressPublisher publisher, int maxInFlightPerSession) -> Behavior<SessionSupervisor.Command>`（所有 Netty 入站通过非阻塞 `tell` 经由 `SessionSupervisor` 创建与路由，严禁在 EventLoop 调用阻塞式 `systemActorOf`）
  - 非阻塞 Logback 配置（`neverBlock=true`）与 Pekko 2.0 调度配置

- [ ] **Step 1: 创建非阻塞日志 `logback-spring.xml` 与 Pekko 配置 `application.conf`**

```xml
<!-- aiot-broker/src/main/resources/logback-spring.xml -->
<configuration>
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{yyyy-MM-dd HH:mm:ss.SSS,UTC} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>

    <!-- 严禁阻塞 Netty EventLoop：队列满直接丢弃低级日志，永不反压网络线程 -->
    <appender name="ASYNC_CONSOLE" class="ch.qos.logback.classic.AsyncAppender">
        <queueSize>8192</queueSize>
        <discardingThreshold>1024</discardingThreshold>
        <neverBlock>true</neverBlock>
        <appender-ref ref="CONSOLE"/>
    </appender>

    <root level="INFO">
        <appender-ref ref="ASYNC_CONSOLE"/>
    </root>
</configuration>
```

```hocon
# aiot-broker/src/main/resources/application.conf
pekko {
  loglevel = "INFO"
  actor {
    default-dispatcher {
      type = Dispatcher
      executor = "fork-join-executor"
      fork-join-executor {
        parallelism-min = 4
        parallelism-factor = 1.0
        parallelism-max = 32
      }
      throughput = 5
    }
  }
}
```

- [ ] **Step 2: 编写 `SessionActorTest`（Kafka 回调乱序时仍按序回 PUBACK）、`SessionSupervisorTest`（晚到的旧连接被关闭）与 `KafkaIngressPublisherTest`（真实配置可构造、同会话按提交顺序发送）**

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.common.model.SessionKey;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionActorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void sendsPubacksStrictlyInRxOrderOnlyAfterKafkaAck() throws Exception {
        Map<Integer, CompletableFuture<IngressPublisher.PublishReceipt>> futures = new ConcurrentHashMap<>();
        List<Integer> sentPubacks = new CopyOnWriteArrayList<>();
        CountDownLatch allAcked = new CountDownLatch(2);

        IngressPublisher publisher = event -> {
            CompletableFuture<IngressPublisher.PublishReceipt> f = new CompletableFuture<>();
            futures.put(event.packetId(), f);
            return f;
        };

        SessionActor.OutboundFrameSink sink = new SessionActor.OutboundFrameSink() {
            @Override
            public void sendPubAck(long epoch, int packetId) {
                sentPubacks.add(packetId);
                allAcked.countDown();
            }

            @Override
            public void closeConnection(long epoch, String reason) {}
        };

        ActorRef<SessionActor.Command> actor = testKit.spawn(
            SessionActor.create(
                new SessionKey("prod", "tbox-01"),
                "tenant-a",
                "tbox-01",
                17L,
                publisher,
                sink,
                16
            )
        );

        actor.tell(new SessionActor.InboundPublish(17L, "aiot/v1/prod/tbox-01/up/telemetry", 1, false, false, 41, new byte[]{1, 2}));
        actor.tell(new SessionActor.InboundPublish(17L, "aiot/v1/prod/tbox-01/up/reply", 1, false, false, 7, new byte[]{3, 4}));

        // 等待两条进入 publisher
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (futures.size() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(2, futures.size());

        // 第二条先完成，不能跳号回 PUBACK
        futures.get(7).complete(new IngressPublisher.PublishReceipt("aiot.ingress.control.v1", 0, 100L));
        Thread.sleep(100);
        assertTrue(sentPubacks.isEmpty());

        // 第一条完成后，必须按 41 -> 7 顺序释放
        futures.get(41).complete(new IngressPublisher.PublishReceipt("aiot.ingress.telemetry.v1", 0, 101L));
        assertTrue(allAcked.await(3, TimeUnit.SECONDS));
        assertEquals(List.of(41, 7), sentPubacks);
    }
}
```

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.common.model.SessionKey;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionSupervisorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @Test
    void closesConnectionWhoseOpenSessionArrivesAfterNewerEpoch() throws Exception {
        IngressPublisher publisher = event -> new CompletableFuture<>();
        ActorRef<SessionSupervisor.Command> supervisor = testKit.spawn(SessionSupervisor.create(publisher, 16));
        SessionKey key = new SessionKey("prod", "tbox-01");
        ClosingSink newer = new ClosingSink();
        ClosingSink stale = new ClosingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(key, "tenant-a", "tbox-01", 2L, newer));
        supervisor.tell(new SessionSupervisor.OpenSession(key, "tenant-a", "tbox-01", 1L, stale));

        assertTrue(stale.closed.await(3, TimeUnit.SECONDS));
        assertEquals(1L, newer.closed.getCount());
    }

    private static final class ClosingSink implements SessionActor.OutboundFrameSink {
        final CountDownLatch closed = new CountDownLatch(1);

        @Override
        public void sendPubAck(long epoch, int packetId) {}

        @Override
        public void closeConnection(long epoch, String reason) {
            closed.countDown();
        }
    }
}
```

```java
// aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.*;

class KafkaIngressPublisherTest {

    @Test
    void buildsRealProducerFromItsOwnConfig() {
        // 构造阶段只校验配置，不需要可达的 Kafka
        assertDoesNotThrow(() -> new KafkaIngressPublisher("127.0.0.1:9092", 16).close());
    }

    @Test
    void sendsEventsOfOneSessionInSubmissionOrder() throws Exception {
        MockProducer<String, byte[]> producer =
            new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
        int total = 2_000;
        try (KafkaIngressPublisher publisher = new KafkaIngressPublisher(producer, total)) {
            List<CompletableFuture<IngressPublisher.PublishReceipt>> receipts = new ArrayList<>();
            for (long rxSeq = 1; rxSeq <= total; rxSeq++) {
                receipts.add(publisher.publish(event(rxSeq)));
            }
            CompletableFuture.allOf(receipts.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
        }

        List<Long> sentRxSeqs = producer.history().stream()
            .map(record -> new String(record.headers().lastHeader("rxSeq").value(), StandardCharsets.UTF_8))
            .map(Long::valueOf)
            .toList();
        assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), sentRxSeqs);
    }

    private static RawIngressEvent event(long rxSeq) {
        return new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            "prod",
            "tenant-a",
            "tbox-01",
            IdGenerator.nextUuidV7(),
            17L,
            rxSeq,
            IngressPriority.TELEMETRY,
            "aiot/v1/prod/tbox-01/up/telemetry",
            1,
            false,
            false,
            (int) rxSeq,
            Instant.now(),
            new byte[]{1}
        );
    }
}
```

- [ ] **Step 3: 运行测试确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest=SessionActorTest,SessionSupervisorTest,KafkaIngressPublisherTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL（`IngressPublisher`、`KafkaIngressPublisher`、`SessionActor`、`SessionSupervisor` 尚未定义）。

- [ ] **Step 4: 实现 `IngressPublisher`、`KafkaIngressPublisher` 与 `SessionActor`**

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.model.RawIngressEvent;
import java.util.concurrent.CompletableFuture;

public interface IngressPublisher extends AutoCloseable {

    CompletableFuture<PublishReceipt> publish(RawIngressEvent event);

    @Override
    default void close() {}

    record PublishReceipt(String topic, int partition, long offset) {}
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.RawIngressEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

public final class KafkaIngressPublisher implements IngressPublisher {

    private final Producer<String, byte[]> producer;
    private final Semaphore inFlightBudget;
    // 只用一个提交线程：每条消息各开一个线程会让同一设备的连续事件并发进入 send，破坏分区内顺序
    private final ExecutorService submitExecutor = Executors.newSingleThreadExecutor(
        Thread.ofPlatform().name("kafka-ingress-submit").daemon(true).factory()
    );

    public KafkaIngressPublisher(String bootstrapServers, int maxInFlight) {
        this(new KafkaProducer<>(producerProperties(bootstrapServers)), maxInFlight);
    }

    KafkaIngressPublisher(Producer<String, byte[]> producer, int maxInFlight) {
        this.producer = producer;
        this.inFlightBudget = new Semaphore(maxInFlight);
    }

    private static Properties producerProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // Kafka 要求 delivery.timeout.ms >= linger.ms + request.timeout.ms，否则构造生产者时抛 ConfigException
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3_000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        return props;
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
        CompletableFuture<PublishReceipt> promise = new CompletableFuture<>();
        if (!inFlightBudget.tryAcquire()) {
            promise.completeExceptionally(new IllegalStateException("Kafka ingress in-flight budget exhausted"));
            return promise;
        }
        // producer.send 可能因元数据拉取或 buffer.memory 阻塞，放到独立提交线程避免阻塞 Actor Dispatcher
        submitExecutor.execute(() -> {
            try {
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                    event.priority().topicName(),
                    null,
                    event.receivedAtUtc().toEpochMilli(),
                    event.partitionKey(),
                    event.payload(),
                    List.of(
                        new RecordHeader("eventId", IdGenerator.toBytes(event.eventId())),
                        new RecordHeader("mqttTopic", event.mqttTopic().getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("epoch", Long.toString(event.epoch()).getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("rxSeq", Long.toString(event.rxSeq()).getBytes(StandardCharsets.UTF_8))
                    )
                );
                producer.send(record, (metadata, ex) -> {
                    inFlightBudget.release();
                    if (ex != null) {
                        promise.completeExceptionally(ex);
                    } else {
                        promise.complete(new PublishReceipt(metadata.topic(), metadata.partition(), metadata.offset()));
                    }
                });
            } catch (Throwable t) {
                inFlightBudget.release();
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    @Override
    public void close() {
        submitExecutor.shutdown();
        producer.close();
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.common.model.SessionKey;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class SessionActor extends AbstractBehavior<SessionActor.Command> {

    public sealed interface Command permits InboundPublish, PersistSucceeded, PersistFailed, DisconnectRequested {}

    public record InboundPublish(
        long epoch,
        String topic,
        int qos,
        boolean dup,
        boolean retain,
        Integer packetId,
        byte[] payload
    ) implements Command {}

    public record PersistSucceeded(long epoch, long rxSeq, IngressPublisher.PublishReceipt receipt) implements Command {}

    public record PersistFailed(long epoch, long rxSeq, Throwable cause) implements Command {}

    public record DisconnectRequested(long epoch, String reason) implements Command {}

    public interface OutboundFrameSink {
        void sendPubAck(long epoch, int packetId);
        void closeConnection(long epoch, String reason);
    }

    private final SessionKey sessionKey;
    private final String tenantId;
    private final String endpointId;
    private final UUID sessionId = IdGenerator.nextUuidV7();
    private final long currentEpoch;
    private final IngressPublisher publisher;
    private final OutboundFrameSink outboundSink;
    private final OrderedAckTracker ackTracker;
    private final IngressTopicClassifier classifier = new IngressTopicClassifier();
    private long qos0Seq = 0L;

    public static Behavior<Command> create(
        SessionKey key,
        String tenantId,
        String endpointId,
        long epoch,
        IngressPublisher publisher,
        OutboundFrameSink sink,
        int maxInFlight
    ) {
        return Behaviors.setup(ctx -> new SessionActor(ctx, key, tenantId, endpointId, epoch, publisher, sink, maxInFlight));
    }

    private SessionActor(
        ActorContext<Command> context,
        SessionKey sessionKey,
        String tenantId,
        String endpointId,
        long epoch,
        IngressPublisher publisher,
        OutboundFrameSink outboundSink,
        int maxInFlight
    ) {
        super(context);
        this.sessionKey = sessionKey;
        this.tenantId = tenantId;
        this.endpointId = endpointId;
        this.currentEpoch = epoch;
        this.publisher = publisher;
        this.outboundSink = outboundSink;
        this.ackTracker = new OrderedAckTracker(maxInFlight);
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(InboundPublish.class, this::onInboundPublish)
            .onMessage(PersistSucceeded.class, this::onPersistSucceeded)
            .onMessage(PersistFailed.class, this::onPersistFailed)
            .onMessage(DisconnectRequested.class, this::onDisconnect)
            .build();
    }

    private Behavior<Command> onInboundPublish(InboundPublish msg) {
        if (msg.epoch() != currentEpoch) {
            return this;
        }
        IngressPriority priority = classifier.classify(msg.topic());
        long rxSeq;
        if (msg.qos() == 1) {
            if (msg.packetId() == null) {
                outboundSink.closeConnection(currentEpoch, "QoS 1 PUBLISH missing packetId");
                return Behaviors.stopped();
            }
            try {
                rxSeq = ackTracker.register(msg.packetId());
            } catch (IllegalStateException full) {
                outboundSink.closeConnection(currentEpoch, "In-flight QoS 1 window exceeded");
                return Behaviors.stopped();
            }
        } else {
            rxSeq = --qos0Seq;
        }

        RawIngressEvent event = new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            sessionKey.scope(),
            tenantId,
            endpointId,
            sessionId,
            currentEpoch,
            rxSeq,
            priority,
            msg.topic(),
            msg.qos(),
            msg.dup(),
            msg.retain(),
            msg.packetId(),
            Instant.now(),
            msg.payload()
        );

        getContext().pipeToSelf(
            publisher.publish(event),
            (receipt, err) -> {
                if (err != null) {
                    return new PersistFailed(currentEpoch, rxSeq, err);
                }
                return new PersistSucceeded(currentEpoch, rxSeq, receipt);
            }
        );
        return this;
    }

    private Behavior<Command> onPersistSucceeded(PersistSucceeded msg) {
        if (msg.epoch() != currentEpoch || msg.rxSeq() <= 0) {
            return this;
        }
        List<Integer> readyPacketIds = ackTracker.markPersisted(msg.rxSeq());
        for (int packetId : readyPacketIds) {
            outboundSink.sendPubAck(currentEpoch, packetId);
        }
        return this;
    }

    private Behavior<Command> onPersistFailed(PersistFailed msg) {
        if (msg.epoch() != currentEpoch) {
            return this;
        }
        if (msg.rxSeq() > 0) {
            // QoS 1 持久化失败或未知：禁止提前 PUBACK，断开原连接，由终端重连后重发
            outboundSink.closeConnection(currentEpoch, "Kafka persistence failed: " + msg.cause().getMessage());
            return Behaviors.stopped();
        }
        return this;
    }

    private Behavior<Command> onDisconnect(DisconnectRequested msg) {
        if (msg.epoch() != currentEpoch) {
            return this;
        }
        outboundSink.closeConnection(currentEpoch, msg.reason());
        return Behaviors.stopped();
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.common.model.SessionKey;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;

import java.util.HashMap;
import java.util.Map;

public final class SessionSupervisor extends AbstractBehavior<SessionSupervisor.Command> {

    public sealed interface Command permits OpenSession, RoutePublish, CloseSession, SessionStopped {}

    public record OpenSession(
        SessionKey sessionKey,
        String tenantId,
        String endpointId,
        long epoch,
        SessionActor.OutboundFrameSink sink
    ) implements Command {}

    public record RoutePublish(SessionKey sessionKey, SessionActor.InboundPublish publish) implements Command {}

    public record CloseSession(SessionKey sessionKey, long epoch, String reason) implements Command {}

    private record SessionStopped(String canonicalKey, long epoch) implements Command {}

    private record ActiveSession(long epoch, ActorRef<SessionActor.Command> ref) {}

    private final IngressPublisher publisher;
    private final int maxInFlightPerSession;
    private final Map<String, ActiveSession> sessions = new HashMap<>();

    public static Behavior<Command> create(IngressPublisher publisher, int maxInFlightPerSession) {
        return Behaviors.setup(ctx -> new SessionSupervisor(ctx, publisher, maxInFlightPerSession));
    }

    private SessionSupervisor(ActorContext<Command> context, IngressPublisher publisher, int maxInFlightPerSession) {
        super(context);
        this.publisher = publisher;
        this.maxInFlightPerSession = maxInFlightPerSession;
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(OpenSession.class, this::onOpenSession)
            .onMessage(RoutePublish.class, this::onRoutePublish)
            .onMessage(CloseSession.class, this::onCloseSession)
            .onMessage(SessionStopped.class, this::onSessionStopped)
            .build();
    }

    private Behavior<Command> onOpenSession(OpenSession msg) {
        String key = msg.sessionKey().canonicalKey();
        ActiveSession existing = sessions.get(key);
        if (existing != null) {
            if (msg.epoch() <= existing.epoch()) {
                // 并发 CONNECT 时旧连接的 OpenSession 可能晚到：它已收到 CONNACK 却不会有 SessionActor，必须关闭
                msg.sink().closeConnection(msg.epoch(), "Superseded by newer connection");
                return this;
            }
            existing.ref().tell(new SessionActor.DisconnectRequested(existing.epoch(), "Superseded by newer connection"));
        }
        String actorName = "session-" + Integer.toHexString(key.hashCode()) + "-" + msg.epoch();
        ActorRef<SessionActor.Command> ref = getContext().spawn(
            SessionActor.create(
                msg.sessionKey(),
                msg.tenantId(),
                msg.endpointId(),
                msg.epoch(),
                publisher,
                msg.sink(),
                maxInFlightPerSession
            ),
            actorName
        );
        getContext().watchWith(ref, new SessionStopped(key, msg.epoch()));
        sessions.put(key, new ActiveSession(msg.epoch(), ref));
        return this;
    }

    private Behavior<Command> onRoutePublish(RoutePublish msg) {
        ActiveSession active = sessions.get(msg.sessionKey().canonicalKey());
        if (active != null && active.epoch() == msg.publish().epoch()) {
            active.ref().tell(msg.publish());
        }
        return this;
    }

    private Behavior<Command> onCloseSession(CloseSession msg) {
        ActiveSession active = sessions.get(msg.sessionKey().canonicalKey());
        if (active != null && active.epoch() == msg.epoch()) {
            active.ref().tell(new SessionActor.DisconnectRequested(msg.epoch(), msg.reason()));
        }
        return this;
    }

    private Behavior<Command> onSessionStopped(SessionStopped msg) {
        ActiveSession active = sessions.get(msg.canonicalKey());
        if (active != null && active.epoch() == msg.epoch()) {
            sessions.remove(msg.canonicalKey());
        }
        return this;
    }
}
```

- [ ] **Step 5: 运行测试验证通过**

Run: `mvn -pl aiot-broker -am test -Dtest=SessionActorTest,SessionSupervisorTest,KafkaIngressPublisherTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS。

- [ ] **Step 6: 提交**

```bash
git add aiot-broker/src/main/resources aiot-broker/src/main/java/com/aiot/broker/ingress aiot-broker/src/main/java/com/aiot/broker/session aiot-broker/src/test/java/com/aiot/broker/session aiot-broker/src/test/java/com/aiot/broker/ingress
git commit -m "feat(broker): implement Pekko Typed SessionActor with Kafka first-write and non-blocking logging"
```

---

### Task 5: Netty 4.2 Broker 接入（Epoll/自适应缓冲/本地校时快路径/`CLOSE_WAIT` 防护）与端到端 PoC 集成测试

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerPocTest.java`

**Interfaces:**
- Consumes: `SessionActor`、`SessionSupervisor`、`IngressPublisher`、`SessionKey`
- Produces:
  - `MqttBrokerServer.start() -> int boundPort`、`MqttBrokerServer.close()`
  - 端到端验证：MQTT 3.1.1 CONNECT（含 KeepAlive 边界校验）→ QoS 1 PUBLISH 经 `SessionSupervisor` 非阻塞路由至 `SessionActor` 首写后回 `PUBACK` → MQTT QoS 0 校时请求由 Broker 本地直回 `t2/t3`（旁路 Kafka）→ 异常关闭无泄漏（`PARANOID` 级别零 `LEAK`）

- [ ] **Step 1: 编写端到端 PoC 测试 `MqttBrokerPocTest`**

```java
// aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerPocTest.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.mqtt.*;
import org.apache.pekko.actor.typed.ActorSystem;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MqttBrokerPocTest {

    @Test
    void handlesConnectQos1PublishAndLocalTimeSyncBypassWithoutByteBufLeak() throws Exception {
        List<RawIngressEvent> persisted = new CopyOnWriteArrayList<>();
        IngressPublisher stubPublisher = event -> {
            persisted.add(event);
            return CompletableFuture.completedFuture(
                new IngressPublisher.PublishReceipt(event.priority().topicName(), 0, persisted.size())
            );
        };

        BrokerNettyConfig config = BrokerNettyConfig.defaultsForTest();
        ActorSystem<SessionSupervisor.Command> system = ActorSystem.create(
            SessionSupervisor.create(stubPublisher, config.maxInFlightPerSession()),
            "aiot-poc-test"
        );

        try (MqttBrokerServer server = new MqttBrokerServer(config, system)) {
            int port = server.start();
            BlockingQueue<MqttMessage> received = new LinkedBlockingQueue<>();

            MultiThreadIoEventLoopGroup clientGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
            try {
                Channel ch = new Bootstrap()
                    .group(clientGroup)
                    .channel(NioSocketChannel.class)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel sc) {
                            sc.pipeline().addLast(new MqttDecoder(65536), MqttEncoder.INSTANCE,
                                new SimpleChannelInboundHandler<MqttMessage>() {
                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
                                        if (msg instanceof MqttPublishMessage pub) {
                                            received.add(pub.copy());
                                        } else {
                                            received.add(msg);
                                        }
                                    }
                                });
                        }
                    })
                    .connect("127.0.0.1", port).sync().channel();

                // 1. CONNECT (MQTT 3.1.1, KeepAlive 60s)
                MqttConnectMessage connect = MqttMessageBuilders.connect()
                    .protocolVersion(MqttVersion.MQTT_3_1_1)
                    .clientId("tbox-017")
                    .keepAlive(60)
                    .cleanSession(false)
                    .build();
                ch.writeAndFlush(connect).sync();

                MqttConnAckMessage connAck = (MqttConnAckMessage) received.poll(3, TimeUnit.SECONDS);
                assertNotNull(connAck);
                assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, connAck.variableHeader().connectReturnCode());

                // 2. QoS 1 PUBLISH (binary payload -> P0 control channel)
                byte[] binaryReply = new byte[]{0x23, 0x23, 0x01, 0x7F};
                MqttPublishMessage publish = MqttMessageBuilders.publish()
                    .topicName("aiot/v1/prod/tbox-017/up/reply")
                    .qos(MqttQoS.AT_LEAST_ONCE)
                    .messageId(41)
                    .payload(Unpooled.wrappedBuffer(binaryReply))
                    .build();
                ch.writeAndFlush(publish).sync();

                MqttPubAckMessage pubAck = (MqttPubAckMessage) received.poll(3, TimeUnit.SECONDS);
                assertNotNull(pubAck);
                assertEquals(41, pubAck.variableHeader().messageId());
                assertEquals(1, persisted.size());
                assertEquals(IngressPriority.CONTROL, persisted.getFirst().priority());
                assertArrayEquals(binaryReply, persisted.getFirst().payload());

                // 3. QoS 0 MQTT 四时间戳校时（必须旁路 Kafka 本地直回 24 字节 t1|t2|t3）
                long t1 = System.currentTimeMillis();
                byte[] t1Bytes = ByteBuffer.allocate(8).putLong(t1).array();
                MqttPublishMessage timeReq = MqttMessageBuilders.publish()
                    .topicName("aiot/v1/prod/tbox-017/up/time")
                    .qos(MqttQoS.AT_MOST_ONCE)
                    .payload(Unpooled.wrappedBuffer(t1Bytes))
                    .build();
                ch.writeAndFlush(timeReq).sync();

                MqttPublishMessage timeResp = (MqttPublishMessage) received.poll(3, TimeUnit.SECONDS);
                assertNotNull(timeResp);
                try {
                    assertEquals("aiot/v1/prod/tbox-017/down/time", timeResp.variableHeader().topicName());
                    assertEquals(24, timeResp.payload().readableBytes());
                    assertEquals(t1, timeResp.payload().readLong());
                    long t2 = timeResp.payload().readLong();
                    long t3 = timeResp.payload().readLong();
                    assertTrue(t3 >= t2);
                    // 确认校时请求没有写入 Kafka stubPublisher
                    assertEquals(1, persisted.size());
                } finally {
                    timeResp.release();
                }

                ch.close().sync();
            } finally {
                clientGroup.shutdownGracefully().sync();
            }
        } finally {
            system.terminate();
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest=MqttBrokerPocTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL（`BrokerNettyConfig`、`MqttBrokerServer` 等尚未定义）。

- [ ] **Step 3: 实现 `BrokerNettyConfig`、`MqttTimeSyncHandler`、`MqttConnectionHandler`、`MqttBrokerServer`**

```java
// aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java
package com.aiot.broker.config;

public record BrokerNettyConfig(
    String host,
    int port,
    int bossThreads,
    int workerThreads,
    int soBacklog,
    int soRcvBufBytes,
    int soSndBufBytes,
    int minRecvBufBytes,
    int initialRecvBufBytes,
    int maxRecvBufBytes,
    int maxMqttFrameBytes,
    int writeBufferLowWaterMark,
    int writeBufferHighWaterMark,
    int minKeepAliveSeconds,
    int maxKeepAliveSeconds,
    int handshakeTimeoutSeconds,
    int maxInFlightPerSession
) {
    public static BrokerNettyConfig defaultsForTest() {
        return new BrokerNettyConfig(
            "127.0.0.1",
            0,
            1,
            2,
            1024,
            32 * 1024,
            32 * 1024,
            256,
            2048,
            64 * 1024,
            64 * 1024,
            32 * 1024,
            64 * 1024,
            30,
            300,
            10,
            64
        );
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java
package com.aiot.broker.transport;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;

public final class MqttTimeSyncHandler {

    private MqttTimeSyncHandler() {}

    public static boolean isTimeSyncTopic(String topic) {
        return topic != null && topic.endsWith("/up/time");
    }

    public static void replyFastPath(ChannelHandlerContext ctx, String requestTopic, ByteBuf payload) {
        long t2 = System.currentTimeMillis();
        if (payload.readableBytes() < 8) {
            return;
        }
        long t1 = payload.getLong(payload.readerIndex());
        String responseTopic = requestTopic.substring(0, requestTopic.length() - "/up/time".length()) + "/down/time";

        ByteBuf out = ctx.alloc().buffer(24);
        out.writeLong(t1);
        out.writeLong(t2);
        out.writeLong(System.currentTimeMillis());

        MqttPublishMessage reply = MqttMessageBuilders.publish()
            .topicName(responseTopic)
            .qos(MqttQoS.AT_MOST_ONCE)
            .payload(out)
            .build();
        ctx.writeAndFlush(reply);
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.model.SessionKey;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.*;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.pekko.actor.typed.ActorRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class MqttConnectionHandler extends SimpleChannelInboundHandler<MqttMessage> {

    private static final Logger log = LoggerFactory.getLogger(MqttConnectionHandler.class);
    private static final AtomicLong EPOCH_GEN = new AtomicLong(1L);

    private final BrokerNettyConfig config;
    private final ActorRef<SessionSupervisor.Command> supervisor;

    private boolean connected = false;
    private long epoch = 0L;
    private SessionKey sessionKey;

    public MqttConnectionHandler(
        BrokerNettyConfig config,
        ActorRef<SessionSupervisor.Command> supervisor
    ) {
        super(true); // autoRelease=true 确保入站 MqttPublishMessage 的 ByteBuf 成对释放
        this.config = config;
        this.supervisor = supervisor;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        if (msg.decoderResult().isFailure()) {
            ctx.close();
            return;
        }
        MqttMessageType type = msg.fixedHeader().messageType();
        if (!connected) {
            if (type != MqttMessageType.CONNECT) {
                ctx.close();
                return;
            }
            handleConnect(ctx, (MqttConnectMessage) msg);
            return;
        }

        switch (type) {
            case PUBLISH -> handlePublish(ctx, (MqttPublishMessage) msg);
            case PINGREQ -> ctx.writeAndFlush(new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0)
            ));
            case DISCONNECT -> ctx.close();
            default -> {
                // 首版 PoC 之外的未支持报文显式断开，避免静默降级
                ctx.close();
            }
        }
    }

    private void handleConnect(ChannelHandlerContext ctx, MqttConnectMessage msg) {
        String clientId = msg.payload().clientIdentifier();
        int keepAlive = msg.variableHeader().keepAliveTimeSeconds();
        if (clientId == null || clientId.isBlank()
            || keepAlive < config.minKeepAliveSeconds()
            || keepAlive > config.maxKeepAliveSeconds()) {
            MqttConnAckMessage reject = MqttMessageBuilders.connAck()
                .returnCode(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED)
                .sessionPresent(false)
                .build();
            ctx.writeAndFlush(reject).addListener(f -> ctx.close());
            return;
        }

        this.connected = true;
        this.epoch = EPOCH_GEN.getAndIncrement();
        this.sessionKey = new SessionKey("prod", clientId);
        long readerIdleSeconds = Math.round(keepAlive * 1.5);
        ctx.pipeline().replace("idleHandler", "idleHandler", new IdleStateHandler(readerIdleSeconds, 0, 0, TimeUnit.SECONDS));

        Channel ch = ctx.channel();
        long boundEpoch = this.epoch;
        SessionActor.OutboundFrameSink sink = new SessionActor.OutboundFrameSink() {
            @Override
            public void sendPubAck(long targetEpoch, int packetId) {
                ch.eventLoop().execute(() -> {
                    if (targetEpoch == boundEpoch && ch.isActive()) {
                        MqttPubAckMessage ack = new MqttPubAckMessage(
                            new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
                            MqttMessageIdVariableHeader.from(packetId)
                        );
                        ch.writeAndFlush(ack);
                    }
                });
            }

            @Override
            public void closeConnection(long targetEpoch, String reason) {
                ch.eventLoop().execute(() -> {
                    if (targetEpoch == boundEpoch && ch.isActive()) {
                        ch.close();
                    }
                });
            }
        };

        // 纯非阻塞 tell 给 SessionSupervisor，避免在 Netty EventLoop 中同步创建 Actor
        supervisor.tell(new SessionSupervisor.OpenSession(
            this.sessionKey,
            "default-tenant",
            clientId,
            boundEpoch,
            sink
        ));

        MqttConnAckMessage connAck = MqttMessageBuilders.connAck()
            .returnCode(MqttConnectReturnCode.CONNECTION_ACCEPTED)
            .sessionPresent(false)
            .build();
        ctx.writeAndFlush(connAck);
    }

    private void handlePublish(ChannelHandlerContext ctx, MqttPublishMessage msg) {
        String topic = msg.variableHeader().topicName();
        MqttQoS qos = msg.fixedHeader().qosLevel();
        if (qos == MqttQoS.EXACTLY_ONCE) {
            ctx.close();
            return;
        }
        // 校时快路径：Broker 本地直回，不经过 Kafka 与 SessionActor
        if (qos == MqttQoS.AT_MOST_ONCE && MqttTimeSyncHandler.isTimeSyncTopic(topic)) {
            MqttTimeSyncHandler.replyFastPath(ctx, topic, msg.payload());
            return;
        }
        ByteBuf buf = msg.payload();
        byte[] copy = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), copy);

        Integer packetId = (qos == MqttQoS.AT_LEAST_ONCE) ? msg.variableHeader().packetId() : null;
        supervisor.tell(new SessionSupervisor.RoutePublish(
            sessionKey,
            new SessionActor.InboundPublish(
                epoch,
                topic,
                qos.value(),
                msg.fixedHeader().isDup(),
                msg.fixedHeader().isRetain(),
                packetId,
                copy
            )
        ));
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent) {
            // 严禁在 EventLoop 阻塞报警，直接关闭连接释放 fd 防 CLOSE_WAIT 堆积
            ctx.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (sessionKey != null) {
            supervisor.tell(new SessionSupervisor.CloseSession(sessionKey, epoch, "Channel inactive"));
            sessionKey = null;
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("Closing MQTT channel due to exception: {}", cause.getMessage());
        ctx.close();
    }
}
```

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionSupervisor;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.pekko.actor.typed.ActorRef;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public final class MqttBrokerServer implements AutoCloseable {

    private final BrokerNettyConfig config;
    private final ActorRef<SessionSupervisor.Command> supervisor;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public MqttBrokerServer(
        BrokerNettyConfig config,
        ActorRef<SessionSupervisor.Command> supervisor
    ) {
        this.config = config;
        this.supervisor = supervisor;
    }

    public int start() throws InterruptedException {
        boolean useEpoll = Epoll.isAvailable();
        var ioFactory = useEpoll ? EpollIoHandler.newFactory() : NioIoHandler.newFactory();
        this.bossGroup = new MultiThreadIoEventLoopGroup(config.bossThreads(), ioFactory);
        this.workerGroup = new MultiThreadIoEventLoopGroup(config.workerThreads(), ioFactory);

        ServerBootstrap bootstrap = new ServerBootstrap()
            .group(bossGroup, workerGroup)
            .channel(useEpoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
            .option(ChannelOption.SO_BACKLOG, config.soBacklog())
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.SO_RCVBUF, config.soRcvBufBytes())
            .childOption(ChannelOption.SO_SNDBUF, config.soSndBufBytes())
            .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
            .childOption(
                ChannelOption.RCVBUF_ALLOCATOR,
                new AdaptiveRecvByteBufAllocator(
                    config.minRecvBufBytes(),
                    config.initialRecvBufBytes(),
                    config.maxRecvBufBytes()
                )
            )
            .childOption(
                ChannelOption.WRITE_BUFFER_WATER_MARK,
                new WriteBufferWaterMark(config.writeBufferLowWaterMark(), config.writeBufferHighWaterMark())
            )
            .childHandler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ch.pipeline().addLast(
                        "idleHandler",
                        new IdleStateHandler(config.handshakeTimeoutSeconds(), 0, 0, TimeUnit.SECONDS)
                    );
                    ch.pipeline().addLast("mqttDecoder", new MqttDecoder(config.maxMqttFrameBytes()));
                    ch.pipeline().addLast("mqttEncoder", MqttEncoder.INSTANCE);
                    ch.pipeline().addLast("mqttHandler", new MqttConnectionHandler(config, supervisor));
                }
            });

        this.serverChannel = bootstrap.bind(config.host(), config.port()).sync().channel();
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    @Override
    public void close() {
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully().syncUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully().syncUninterruptibly();
        }
    }
}
```

- [ ] **Step 4: 运行全量单测与 PoC 集成测试（开启 PARANOID 内存泄漏检测）**

Run: `mvn test`
Expected: PASS，日志中零 `LEAK: ByteBuf.release() was not called`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): wire Netty 4.2 Epoll/NIO server, local time-sync fast path, and end-to-end PoC test"
```

---

### Task 6: 编写 Linux / JVM / Netty 生产调优与 PoC 压测基线文档

**Files:**
- Create: `docs/ops/linux-jvm-tuning-baseline.md`

**Interfaces:**
- Consumes: `BrokerNettyConfig`、`logback-spring.xml`、V1.2 第 6 与第 8 节
- Produces: 可直接对照执行的 Linux 内核参数、JVM ZGC/堆外内存参数、Netty 诊断项与 PoC 退出门槛清单

- [ ] **Step 1: 创建 `docs/ops/linux-jvm-tuning-baseline.md`**

```markdown
# AIoT Broker Linux / JVM / Netty 工程调优与 PoC 基线

用于指导 `aiot-broker` 单机 10 万长连接 PoC 与生产环境基线配置（基于 Java 25 LTS + Netty 4.2 + Linux Epoll）。

## 1. Linux 内核与网络参数

- 文件句柄上限（避免 `Too many open files`）：`/etc/security/limits.conf` 与 systemd `LimitNOFILE=1048576`，内核 `fs.file-max >= 2097152`。
- 建连队列与端口：调优 `net.core.somaxconn=65535`、`net.ipv4.tcp_max_syn_backlog=65535`、`net.ipv4.ip_local_port_range="10240 65535"`。
- TCP 缓冲区：海量连接起步采用 `SO_RCVBUF=32KB`、`SO_SNDBUF=32KB`，配合内核自适应，禁止盲目放大导致单连接内存失控。
- 软中断均衡：启用网卡多队列（RSS）与 Linux **RPS**（`/sys/class/net/<iface>/queues/rx-*/rps_cpus`），避免所有软中断打在 `CPU0`。
- `CLOSE_WAIT` 监控：将 `ss -ant state close-wait | wc -l` 与进程打开 fd 数纳入节点健康告警，发现激增立即排查 `EventLoop` 阻塞或异常漏关 `Channel`。

## 2. JVM（Java 25 LTS）与 Netty 参数

- GC 选型：PoC 优先对比 **Generational ZGC**（`-XX:+UseZGC`）与 G1GC，重点观测心跳集中到达期与重连期的停顿毛刺（防止长 STW 误触发大量 1.5×KeepAlive 断开）。
- 堆外内存上限：显式设置 `-XX:MaxDirectMemorySize`（与堆内存独立预算，并作为 Broker 自保护阈值之一），监控 Netty `PooledByteBufAllocator.DEFAULT.metric().usedDirectMemory()`。
- 内存泄漏检查：单元与集成测试强制 `-Dio.netty.leakDetection.level=PARANOID`，预发压测使用 `SIMPLE` / `ADVANCED`。
- 异步日志防阻塞：Logback `AsyncAppender` 必须保持 `<neverBlock>true</neverBlock>`；若切换 Log4j2 必须设置 `AsyncQueueFullPolicy=Discard`，严禁磁盘 WIO 抖动卡死 `EventLoop`。
- KeepAlive 边界：产品档案默认收敛至 `30s..300s`，防止过短引发信令风暴、过长被运营商 NAT 静默踢掉或使定时对象长期驻留老年代。

## 3. PoC 退出门槛（执行记录表）

| 验证项 | 命令 / 工具 | 通过标准 |
| --- | --- | --- |
| 依赖矩阵与全量单测 | `mvn test`（含 `leakDetection=PARANOID`） | 全部绿灯，零 `LEAK` 日志 |
| 本地校时快路径 RTT | 标准 MQTT 客户端向 `/up/time` 发 QoS 0 | 24 字节回复，不写 Kafka，云内 P99 < 5ms |
| 压缩炸弹拦截 | `BoundedDecompressorTest` + 压测畸形帧 | 超 `maxOutputBytes` 立即终止，堆内存不飙升 |
| 历史积压下 P0 回执 | 向 `history` 注入积压同时发 `reply` | `control` 通道消费不受 `history` 积压影响 |
| 单机长连接内存与 `CLOSE_WAIT` | 标准压测客户端建连 + 模拟异常断连 | 记录单连接堆/堆外内存均值，断连后 `CLOSE_WAIT` 归零 |
```

- [ ] **Step 2: 校验 Markdown 格式与链接**

Run: `git diff --check`
Expected: 退出码 `0`，无空白或格式警告。

- [ ] **Step 3: 提交**

```bash
git add docs/ops/linux-jvm-tuning-baseline.md
git commit -m "docs(ops): add Linux, Java 25 JVM, and Netty 4.2 tuning baseline for broker PoC"
```

---

## 后续分期计划（独立拆分，不在本计划范围内）

- **Phase 2**：Broker 集群化（Redis 会话目录与节点心跳、JWT 本地验签与吊销名单、连接抢占与 `ForceDisconnect`、四个自保护阈值、`preStop` 限速排空）与 `aiot-bootstrap`。
- **Phase 3**：`aiot-platform` 的 `aiot-protocol`（二进制插件注册表与脱敏黄金样例回归）与 `aiot-core`（下行 gRPC `DeliverDownlink`、应用层重试、Redis 唤醒的 RRPC、通知加回执状态机与七项 P0）。
- **Phase 4**：`aiot-platform` 的 `aiot-router`（固定对外 Kafka Topic 与 ACL）与 `aiot-openapi`（应用鉴权、限流、审计、按 `messageId` 的阶段查询）。
