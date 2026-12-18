# AIoT 实施计划 1：`aiot-broker` 接入与上行（V1.4）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付一个可独立验证的接入节点：终端用设备 JWT 建连，原帧按级别有界写入 Kafka，QoS 1 按序确认，会话事件可补发。

**Architecture:** 先完成[路线图的计划 0](2026-12-17-aiot-implementation-roadmap.md)评审，再把[架构 V1.4](../specs/2026-12-17-aiot-architecture-design.md)第 4.4 节的契约落到 `aiot-common` 和 `aiot-contract`。Netty 管连接，Pekko Typed 的会话 Actor 管确认窗口，三条 Kafka 发送通道隔离控制、实时和补传。Redis/Valkey 保存归属、心跳和可恢复的会话事件；Broker 不连接 PostgreSQL。

**Tech Stack:** Java 25 LTS、Maven 3.9+、Spring Boot 4.0.10、Netty 4.2.22.Final、Pekko Typed 2.0.0、Kafka 客户端 4.4.0、Lettuce、Protobuf、JUnit 和 Testcontainers。完整版本及插件在 Task 1。

## Global Constraints

- 这是供评审的实施说明。以下命令从仓库根目录执行，文档中的“创建”块给出完整文件。需要 Java 25、Maven 和可用的 Docker，提前准备 `valkey/valkey:8-alpine` 和 `apache/kafka-native:4.1.0`。测试容器不等于生产拓扑。
- 单企业内部使用；`scope` 只标识环境。MQTT Client ID 等于 JWT 的 `sub`，不相信载荷自报的身份。JWT 包含 `productId`、`productRevision`，会话和原帧沿用建连时的绑定；不使用真实终端数据、凭据或协议附件作为示例。
- 只实现受控 MQTT 3.1.1 over TLS 子集：`Clean Session=1`，`Session Present=0`，下行主题按模板隐式订阅。拒绝遗嘱、持久会话请求、保留发布与 QoS 2 发布。生产实机兼容性需单独确认。
- 每次连接生成新的 UUIDv7 `connectionId`。`epoch` 只在连续目录中递增；不得凭它单独判定归属。过期注销、迟到网络回调和旧 Actor 退出不得操作新连接。
- Netty 复制前及 Kafka 提交时均限制条数和字节；网络线程和 Actor 不同步等待外部服务。按授权 Topic 的类型段分类，`reply` 为 P0、`history` 为 P2，其余普通上行为 P1。QoS 0 校时在 Broker 直接回复。
- Kafka Key 固定 `scope:endpointId`，上行值保持原始字节。只有 Kafka 明确成功且同一连接前序无缺口时才回 `PUBACK`；不承诺不同 Topic 的消费顺序。Kafka 失败不能降级为内存确认。
- 上下线事件先登记、后投递，按 `eventId` 幂等处理重复；Redis 本身丢写或不可用时可能留下历史缺口。原始遥测不经过该待发区。测试启用 Netty `PARANOID` 泄漏检测。
- 计划 2 负责跨节点抢占、下行、目录切换后的集群对账、节点级就绪与限速排空；计划 3 签发真实入口票据；计划 4 发布产品模板、执行演示解码并补齐节点失效历史。本计划用配置的节点级帧长与 Keep Alive、合成 JWT 和固定 Topic 模板联调。

## 阅读与验收路径

从空工程按顺序执行。每个任务只提交本步清单中的文件。红灯步骤应检查失败原因，而非只看非零退出码。第三方依赖缺失、Docker 不可达或插件下载错误不是预期红灯。

| 任务 | 职责 | 对应规格 |
| --- | --- | --- |
| 1 | 构建骨架与会话协议 | 4.3、4.4、8.3 |
| 2 | 标识与原帧契约 | 4.3、4.4 |
| 3 | 产品绑定的设备 JWT | 4.4、7.4 |
| 4 | Topic 分级与连续确认窗口 | 5.1、5.2 |
| 5 | 三个有界 Kafka 发送通道 | 4.4、5.1、5.2 |
| 6 | 连接归属、条件注销与未知写补偿 | 4.3、7.2 |
| 7 | 节点心跳、吊销名单与公钥轮换 | 7.2、7.4 |
| 8 | 上下线事件待发与重放 | 5.1、8.3 |
| 9 | 会话生命周期、抢占和确认 | 5.1、5.2、7.1～7.3 |
| 10 | Topic 授权与 MQTT 校时 | 4.1、5.2 |
| 11 | Netty 接入、复制前准入与背压 | 5.1、5.2、7.1、7.3、7.4 |
| 12 | 启动、停机与真实依赖联调 | 3.4、4.4、7.2、8.3 |
| 13 | 运行手册与阶段验收 | 9 |

## 文件清单

路径相对于仓库根目录；编号表示创建该文件的任务。代码仅放在其所属任务，不用从其他分支复制。

```text
01  .gitignore
01  aiot-broker/pom.xml
01  aiot-common/pom.xml
01  aiot-contract/pom.xml
01  aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto
01  aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java
01  pom.xml
02  aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java
02  aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java
02  aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java
02  aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java
02  aiot-common/src/main/java/com/aiot/common/model/SessionKey.java
02  aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java
02  aiot-common/src/test/java/com/aiot/common/model/ModelTest.java
03  aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java
03  aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java
03  aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java
03  aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java
03  aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java
03  aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java
04  aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java
04  aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java
04  aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
04  aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
05  aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java
05  aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java
05  aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java
05  aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
06  aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java
06  aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java
06  aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java
06  aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java
06  aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
07  aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java
07  aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java
07  aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java
07  aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java
07  aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java
08  aiot-broker/src/main/java/com/aiot/broker/outbox/RedisSessionOutbox.java
08  aiot-broker/src/test/java/com/aiot/broker/outbox/RedisSessionOutboxTest.java
09  aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java
09  aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java
09  aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java
09  aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java
09  aiot-broker/src/main/resources/application.conf
09  aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
09  aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
09  aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java
10  aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java
10  aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java
10  aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java
10  aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java
11  aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java
11  aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java
11  aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java
11  aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java
11  aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java
11  aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java
11  aiot-broker/src/test/java/com/aiot/broker/transport/ConnectionFlowTest.java
11  aiot-broker/src/test/java/com/aiot/broker/transport/IngressBudgetTest.java
11  aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java
11  aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java
12  aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java
12  aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java
12  aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java
12  aiot-broker/src/main/resources/application.yml
12  aiot-broker/src/main/resources/logback-spring.xml
12  aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
13  docs/ops/broker-runbook.md
```

---

### Task 1: 构建骨架与会话协议

**Files:**
- Create: `.gitignore`
- Create: `aiot-broker/pom.xml`
- Create: `aiot-common/pom.xml`
- Create: `aiot-contract/pom.xml`
- Create: `aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto`
- Test: `aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java`
- Create: `pom.xml`

**Interfaces:**
- Consumes: 计划 0 通过的字段表及 Java 25 工具链。
- Produces: 三个 Maven 模块；生成 `SessionEvent`、`SessionEventType`、`DisconnectReason`。保留字段号 4，`connection_id` 用字段号 14。

先锁定字段号、枚举值和编解码往返。根 POM 管版本，Broker 入口到 Task 12 才创建，此处不要打包。

- [ ] **Step 1: 建立 Maven 模块与版本矩阵**

创建 `.gitignore`：

```gitignore
target/
```

创建 `aiot-broker/pom.xml`：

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
            <groupId>com.aiot</groupId>
            <artifactId>aiot-contract</artifactId>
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
            <groupId>io.lettuce</groupId>
            <artifactId>lettuce-core</artifactId>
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
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-kafka</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.netty</groupId>
            <artifactId>netty-pkitesting</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

创建 `aiot-common/pom.xml`：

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
            <groupId>com.nimbusds</groupId>
            <artifactId>nimbus-jose-jwt</artifactId>
        </dependency>
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
</project>
```

创建 `aiot-contract/pom.xml`：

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

    <artifactId>aiot-contract</artifactId>

    <dependencies>
        <dependency>
            <groupId>com.google.protobuf</groupId>
            <artifactId>protobuf-java</artifactId>
        </dependency>
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>io.github.ascopes</groupId>
                <artifactId>protobuf-maven-plugin</artifactId>
                <configuration>
                    <protoc>${protobuf.version}</protoc>
                </configuration>
                <executions>
                    <execution>
                        <goals>
                            <goal>generate</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

创建 `pom.xml`：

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
        <module>aiot-contract</module>
        <module>aiot-broker</module>
    </modules>

    <properties>
        <java.version>25</java.version>
        <maven.compiler.release>25</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <scala.binary.version>2.13</scala.binary.version>
        <!-- 覆盖 Spring Boot BOM 的同名属性 -->
        <netty.version>4.2.22.Final</netty.version>
        <kafka.version>4.4.0</kafka.version>
        <pekko.version>2.0.0</pekko.version>
        <uuid-creator.version>6.1.1</uuid-creator.version>
        <nimbus-jose-jwt.version>10.11.1</nimbus-jose-jwt.version>
        <protobuf.version>4.37.0</protobuf.version>
        <protobuf-maven-plugin.version>5.1.13</protobuf-maven-plugin.version>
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
                <groupId>com.google.protobuf</groupId>
                <artifactId>protobuf-java</artifactId>
                <version>${protobuf.version}</version>
            </dependency>
            <dependency>
                <groupId>com.github.f4b6a3</groupId>
                <artifactId>uuid-creator</artifactId>
                <version>${uuid-creator.version}</version>
            </dependency>
            <dependency>
                <groupId>com.nimbusds</groupId>
                <artifactId>nimbus-jose-jwt</artifactId>
                <version>${nimbus-jose-jwt.version}</version>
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
                <plugin>
                    <groupId>io.github.ascopes</groupId>
                    <artifactId>protobuf-maven-plugin</artifactId>
                    <version>${protobuf-maven-plugin.version}</version>
                </plugin>
            </plugins>
        </pluginManagement>
    </build>
</project>
```

- [ ] **Step 2: 先创建测试与所需夹具**

创建 `aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java`：

```java
// aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java
package com.aiot.contract.v1;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionEventContractTest {

    @Test
    void keepsPublishedFieldNumbersAndEnumValuesStable() throws Exception {
        assertTrue(SessionEvent.getDescriptor().isReservedNumber(4));
        assertEquals(14, SessionEvent.getDescriptor().findFieldByName("connection_id").getNumber());
        assertEquals(6, SessionEvent.getDescriptor().findFieldByName("epoch").getNumber());
        assertEquals(12, SessionEvent.getDescriptor().findFieldByName("reason").getNumber());
        assertEquals(3, DisconnectReason.SUPERSEDED.getNumber());
        assertEquals(11, DisconnectReason.NODE_FAILED.getNumber());

        SessionEvent offline = SessionEvent.newBuilder()
            .setType(SessionEventType.OFFLINE)
            .setEndpointId("tbox-017")
            .setEpoch(42L)
            .setReason(DisconnectReason.KEEPALIVE_TIMEOUT)
            .build();

        SessionEvent parsed = SessionEvent.parseFrom(offline.toByteArray());
        assertEquals(SessionEventType.OFFLINE, parsed.getType());
        assertEquals(42L, parsed.getEpoch());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, parsed.getReason());
    }
}
```

- [ ] **Step 3: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-contract -am test`

Expected: FAIL，`protobuf-maven-plugin` 报 `NO SOURCES`：还没有任何 `.proto` 文件。

- [ ] **Step 4: 实现并接入本步接口**

创建 `aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto`：

```protobuf
// aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto
syntax = "proto3";

package aiot.contract.v1;

option java_package = "com.aiot.contract.v1";
option java_multiple_files = true;

// Broker 在建连成功与连接关闭时各写一条，Kafka 记录头 kind=session。
// 字段号一经发布不得复用或改变类型。
message SessionEvent {
  bytes event_id = 1;            // UUIDv7，16 字节
  SessionEventType type = 2;
  string scope = 3;
  reserved 4;  // 旧草案移除的字段，禁止复用
  string endpoint_id = 5;
  int64 epoch = 6;               // 连接代次，平台按 (endpoint_id, epoch) 合并上线与下线
  string node_id = 7;
  string boot_id = 8;
  int64 occurred_at_ms = 9;      // UTC 毫秒
  string remote_address = 10;    // 仅 ONLINE 携带
  int32 keep_alive_seconds = 11; // 仅 ONLINE 携带
  DisconnectReason reason = 12;  // 仅 OFFLINE 携带
  bytes connection_id = 14;     // UUIDv7 的 16 字节，唯一标识本次连接
  bool estimated = 13;           // 节点失效后由平台补发的下线事件为 true
}

enum SessionEventType {
  SESSION_EVENT_TYPE_UNSPECIFIED = 0;
  ONLINE = 1;
  OFFLINE = 2;
}

enum DisconnectReason {
  DISCONNECT_REASON_UNSPECIFIED = 0;
  NORMAL_DISCONNECT = 1;  // 终端发送 DISCONNECT
  KEEPALIVE_TIMEOUT = 2;  // 读空闲超过 1.5 倍 Keep Alive
  SUPERSEDED = 3;         // 被同一终端的新连接抢占
  FORCED = 4;             // 平台强制断连
  DRAINING = 5;           // 发布排空
  PROTOCOL_ERROR = 6;     // 违反首版协议子集
  NOT_AUTHORIZED = 7;     // 发布到未授权 Topic
  PERSIST_FAILED = 8;     // Kafka 首写失败或结果未知
  CONNECTION_LOST = 9;    // 对端断开或网络异常
  BROKER_SHUTDOWN = 10;   // Broker 进程退出
  NODE_FAILED = 11;       // 节点心跳过期，由平台补发
}
```

- [ ] **Step 5: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-contract -am test`

Expected: PASS，`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 6: 核对暂存范围并提交**

```bash
git add -- .gitignore \
  aiot-broker/pom.xml \
  aiot-common/pom.xml \
  aiot-contract/pom.xml \
  aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto \
  aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java \
  pom.xml
git diff --cached --check
git commit -m "build: 构建骨架与会话协议"
```

---

### Task 2: 标识与原帧契约

**Files:**
- Create: `aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/SessionKey.java`
- Test: `aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java`
- Test: `aiot-common/src/test/java/com/aiot/common/model/ModelTest.java`

**Interfaces:**
- Consumes: Task 1 的公共模块依赖。
- Produces: `IdGenerator.nextUuidV7()`、`toBytes(UUID)`、`fromBytes(byte[])`，`SessionKey.canonicalKey()`、`PartitionKeys.of(scope, endpointId)`、`RawIngressEvent.partitionKey()`。

`receivedAtUtc` 用于记录时间，`deadlineNanos` 只用于本进程单调时钟预算，不跨节点传递。产品修订和连接 UUID 不参与分区。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java`：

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

创建 `aiot-common/src/test/java/com/aiot/common/model/ModelTest.java`：

```java
// aiot-common/src/test/java/com/aiot/common/model/ModelTest.java
package com.aiot.common.model;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ModelTest {

    @Test
    void sessionKeyRejectsBlankPartsAndBuildsCanonicalKey() {
        assertEquals("prod:tbox-017", new SessionKey("prod", "tbox-017").canonicalKey());
        assertThrows(IllegalArgumentException.class, () -> new SessionKey("prod", " "));
        assertThrows(NullPointerException.class, () -> new SessionKey(null, "tbox-017"));
    }

    @Test
    void ingressEventPartitionKeyIsStablePerEndpoint() {
        RawIngressEvent first = event(UUID.randomUUID(), 1L);
        RawIngressEvent second = event(UUID.randomUUID(), 2L);

        assertEquals("prod:tbox-017", first.partitionKey());
        assertEquals("tbox-m1-r3", first.productRevision());
        assertNotEquals(first.connectionId(), second.connectionId());
        assertEquals(first.partitionKey(), second.partitionKey());
        assertNotEquals(first.partitionKey(), PartitionKeys.of("test", first.endpointId()));
    }

    @Test
    void prioritiesMapToTieredIngressTopics() {
        assertEquals("aiot.ingress.control.v1", IngressPriority.CONTROL.topicName());
        assertEquals("aiot.ingress.telemetry.v1", IngressPriority.TELEMETRY.topicName());
        assertEquals("aiot.ingress.history.v1", IngressPriority.HISTORY.topicName());
    }

    private static RawIngressEvent event(UUID eventId, long rxSeq) {
        return new RawIngressEvent(
            eventId, "prod", "tbox-017", 7L, rxSeq, IngressPriority.TELEMETRY,
            "aiot/v1/prod/tbox-017/up/telemetry", 1, false, (int) rxSeq, Instant.now(), new byte[]{1},
            "tbox-m1", "tbox-m1-r3", UUID.randomUUID(), System.nanoTime() + 1_000_000_000L
        );
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-common -am test -Dtest='IdGeneratorTest,ModelTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java`：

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

创建 `aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java`：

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

创建 `aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java`：

```java
// aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java
package com.aiot.common.model;

public final class PartitionKeys {

    private PartitionKeys() {}

    /** 上行与会话事件使用相同的认证身份作键，不承诺跨 Topic 有序。 */
    public static String of(String scope, String endpointId) {
        return scope + ":" + endpointId;
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java`：

```java
// aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java
package com.aiot.common.model;

import java.time.Instant;
import java.util.UUID;

public record RawIngressEvent(
    UUID eventId,
    String scope,
    String endpointId,
    long epoch,
    long rxSeq,
    IngressPriority priority,
    String mqttTopic,
    int qos,
    boolean dup,
    Integer packetId,
    Instant receivedAtUtc,
    byte[] payload,
    String productId,
    String productRevision,
    UUID connectionId,
    long deadlineNanos
) {
    public String partitionKey() {
        return PartitionKeys.of(scope, endpointId);
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/model/SessionKey.java`：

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

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-common -am test -Dtest='IdGeneratorTest,ModelTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 4, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java \
  aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java \
  aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java \
  aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java \
  aiot-common/src/main/java/com/aiot/common/model/SessionKey.java \
  aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java \
  aiot-common/src/test/java/com/aiot/common/model/ModelTest.java
git diff --cached --check
git commit -m "feat: 标识与原帧契约"
```

---

### Task 3: 产品绑定的设备 JWT

**Files:**
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java`
- Test: `aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java`

**Interfaces:**
- Consumes: Task 1 中的 JOSE 与签名依赖。
- Produces: `DeviceClaims`、`DeviceJwtIssuer.issue(DeviceClaims)`、`DeviceJwtVerifier.verify(String, Instant)` 和 `replaceKeys(Map<String,ECPublicKey>)`。

验证 ES256 与 `kid` 轮换，缺失身份、产品或修订时拒绝。签发只供测试及后续 Bootstrap 使用，运行中的 Broker 只加载公钥。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java`：

```java
// aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java
package com.aiot.common.auth;

import com.aiot.common.auth.InvalidTokenException.Reason;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DeviceJwtTest {

    private static final Instant NOW = Instant.parse("2026-12-17T00:00:00Z");

    private KeyPair current;
    private DeviceJwtVerifier verifier;

    @BeforeEach
    void setUp() throws Exception {
        current = newKeyPair();
        verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("k1", (ECPublicKey) current.getPublic()));
    }

    @Test
    void verifiesTokenIssuedWithMatchingKidAndReturnsAllClaims() throws Exception {
        DeviceClaims claims = claims(NOW.plusSeconds(3600));
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims);

        assertEquals("tbox-m1", SignedJWT.parse(token).getJWTClaimsSet().getStringClaim("productId"));
        assertFalse(SignedJWT.parse(token).getJWTClaimsSet().getClaims().containsKey("tenantId"));
        assertEquals(claims, verifier.verify(token, NOW));
    }

    @Test
    void keepsOldKeyUsableDuringRotation() throws Exception {
        KeyPair next = newKeyPair();
        verifier.replaceKeys(Map.of(
            "k1", (ECPublicKey) current.getPublic(),
            "k2", (ECPublicKey) next.getPublic()
        ));
        DeviceClaims claims = claims(NOW.plusSeconds(60));

        assertEquals(claims, verifier.verify(new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims), NOW));
        assertEquals(claims, verifier.verify(new DeviceJwtIssuer("k2", (ECPrivateKey) next.getPrivate()).issue(claims), NOW));
    }

    @Test
    void rejectsExpiredToken() {
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims(NOW));

        assertEquals(Reason.EXPIRED, reasonOf(token));
    }

    @Test
    void rejectsUnknownKidAndForeignSignature() throws Exception {
        KeyPair foreign = newKeyPair();
        DeviceClaims claims = claims(NOW.plusSeconds(60));

        assertEquals(Reason.UNKNOWN_KEY, reasonOf(new DeviceJwtIssuer("k9", (ECPrivateKey) foreign.getPrivate()).issue(claims)));
        assertEquals(Reason.BAD_SIGNATURE, reasonOf(new DeviceJwtIssuer("k1", (ECPrivateKey) foreign.getPrivate()).issue(claims)));
    }

    @Test
    void rejectsTamperedPayload() {
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) current.getPrivate()).issue(claims(NOW.plusSeconds(60)));
        String[] parts = token.split("\\.");
        String forgedBody = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
            new String(java.util.Base64.getUrlDecoder().decode(parts[1])).replace("tbox-017", "tbox-018").getBytes()
        );

        assertEquals(Reason.BAD_SIGNATURE, reasonOf(parts[0] + "." + forgedBody + "." + parts[2]));
    }

    @Test
    void rejectsHs256TokenSignedWithThePublicKeyBytes() throws Exception {
        SignedJWT forged = new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.HS256).keyID("k1").build(),
            new JWTClaimsSet.Builder().subject("tbox-017").expirationTime(Date.from(NOW.plusSeconds(60))).build()
        );
        forged.sign(new MACSigner(current.getPublic().getEncoded()));

        assertEquals(Reason.UNSUPPORTED_ALGORITHM, reasonOf(forged.serialize()));
    }

    @Test
    void rejectsGarbageAndUnsignedTokens() {
        assertEquals(Reason.MALFORMED, reasonOf("not-a-jwt"));
        assertEquals(Reason.MALFORMED, reasonOf("eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0Ym94LTAxNyJ9."));
    }

    @Test
    void roundTripsKeysThroughBase64Der() {
        ECPublicKey restored = EcKeys.publicKeyFromBase64(EcKeys.toBase64(current.getPublic()));
        ECPrivateKey restoredPrivate = EcKeys.privateKeyFromBase64(EcKeys.toBase64(current.getPrivate()));

        assertEquals(current.getPublic(), restored);
        assertEquals(current.getPrivate(), restoredPrivate);
        assertThrows(IllegalArgumentException.class, () -> EcKeys.publicKeyFromBase64("AAAA"));
    }

    private Reason reasonOf(String token) {
        return assertThrows(InvalidTokenException.class, () -> verifier.verify(token, NOW)).reason();
    }

    private static DeviceClaims claims(Instant expiresAt) {
        return new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 5L, "jti-0001", expiresAt);
    }

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-common -am test -Dtest='DeviceJwtTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java`：

```java
// aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java
package com.aiot.common.auth;

import java.time.Instant;
import java.util.Objects;

/** 短期设备 JWT 的声明。`endpointId` 对应 JWT 的 `sub`。 */
public record DeviceClaims(
    String endpointId,
    String scope,
    String productId,
    String productRevision,
    long aclVersion,
    String jti,
    Instant expiresAt
) {
    public DeviceClaims {
        Objects.requireNonNull(endpointId, "endpointId");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(productId, "productId");
        Objects.requireNonNull(productRevision, "productRevision");
        Objects.requireNonNull(jti, "jti");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java`：

```java
// aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java
package com.aiot.common.auth;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import java.security.interfaces.ECPrivateKey;
import java.util.Date;

/** 只有 aiot-bootstrap 持有私钥并使用本类。 */
public final class DeviceJwtIssuer {

    private final String kid;
    private final JWSSigner signer;

    public DeviceJwtIssuer(String kid, ECPrivateKey privateKey) {
        this.kid = kid;
        try {
            this.signer = new ECDSASigner(privateKey);
        } catch (JOSEException e) {
            throw new IllegalArgumentException("Private key is not usable for ES256", e);
        }
    }

    public String issue(DeviceClaims claims) {
        JWSHeader header = new JWSHeader.Builder(JWSAlgorithm.ES256).keyID(kid).type(JOSEObjectType.JWT).build();
        JWTClaimsSet body = new JWTClaimsSet.Builder()
            .subject(claims.endpointId())
            .claim("scope", claims.scope())
            .claim("productId", claims.productId())
            .claim("productRevision", claims.productRevision())
            .claim("aclVersion", claims.aclVersion())
            .jwtID(claims.jti())
            .expirationTime(Date.from(claims.expiresAt()))
            .build();
        SignedJWT jwt = new SignedJWT(header, body);
        try {
            jwt.sign(signer);
        } catch (JOSEException e) {
            throw new IllegalStateException("ES256 signing failed", e);
        }
        return jwt.serialize();
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java`：

```java
// aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java
package com.aiot.common.auth;

import com.aiot.common.auth.InvalidTokenException.Reason;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSVerifier;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;

import java.security.interfaces.ECPublicKey;
import java.text.ParseException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Broker 建连时的本地验签：只接受 ES256，按 Header 的 kid 选公钥，不访问任何存储。
 * 线程安全；{@link #replaceKeys} 整体替换公钥表，用于轮换。
 */
public final class DeviceJwtVerifier {

    private volatile Map<String, JWSVerifier> verifiersByKid = Map.of();

    public void replaceKeys(Map<String, ECPublicKey> publicKeysByKid) {
        Map<String, JWSVerifier> next = new HashMap<>();
        publicKeysByKid.forEach((kid, key) -> {
            try {
                next.put(kid, new ECDSAVerifier(key));
            } catch (JOSEException e) {
                throw new IllegalArgumentException("Public key " + kid + " is not usable for ES256", e);
            }
        });
        this.verifiersByKid = Map.copyOf(next);
    }

    public int keyCount() {
        return verifiersByKid.size();
    }

    public DeviceClaims verify(String token, Instant now) throws InvalidTokenException {
        SignedJWT jwt;
        JWTClaimsSet body;
        try {
            jwt = SignedJWT.parse(token);
            body = jwt.getJWTClaimsSet();
        } catch (ParseException | RuntimeException e) {
            throw new InvalidTokenException(Reason.MALFORMED);
        }
        // 先固定算法再选密钥，杜绝 alg=none 与 HS256 以公钥作共享密钥的混淆攻击
        if (!JWSAlgorithm.ES256.equals(jwt.getHeader().getAlgorithm())) {
            throw new InvalidTokenException(Reason.UNSUPPORTED_ALGORITHM);
        }
        String kid = jwt.getHeader().getKeyID();
        JWSVerifier verifier = kid == null ? null : verifiersByKid.get(kid);
        if (verifier == null) {
            throw new InvalidTokenException(Reason.UNKNOWN_KEY);
        }
        try {
            if (!jwt.verify(verifier)) {
                throw new InvalidTokenException(Reason.BAD_SIGNATURE);
            }
        } catch (JOSEException e) {
            throw new InvalidTokenException(Reason.BAD_SIGNATURE);
        }
        if (body.getExpirationTime() == null || !now.isBefore(body.getExpirationTime().toInstant())) {
            throw new InvalidTokenException(Reason.EXPIRED);
        }
        try {
            String endpointId = body.getSubject();
            String scope = body.getStringClaim("scope");
            String productId = body.getStringClaim("productId");
            String productRevision = body.getStringClaim("productRevision");
            Long aclVersion = body.getLongClaim("aclVersion");
            String jti = body.getJWTID();
            if (isBlank(endpointId) || isBlank(scope)
                || isBlank(productId) || isBlank(productRevision) || aclVersion == null || isBlank(jti)) {
                throw new InvalidTokenException(Reason.MISSING_CLAIM);
            }
            return new DeviceClaims(
                endpointId, scope, productId, productRevision, aclVersion, jti, body.getExpirationTime().toInstant()
            );
        } catch (ParseException e) {
            throw new InvalidTokenException(Reason.MISSING_CLAIM);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java`：

```java
// aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java
package com.aiot.common.auth;

import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyFactory;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/** P-256 密钥与 Base64(DER) 文本互转：公钥为 X.509 SubjectPublicKeyInfo，私钥为 PKCS#8。 */
public final class EcKeys {

    private EcKeys() {}

    public static ECPublicKey publicKeyFromBase64(String base64Der) {
        try {
            byte[] der = Base64.getDecoder().decode(base64Der.trim());
            return (ECPublicKey) KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(der));
        } catch (GeneralSecurityException | IllegalArgumentException | ClassCastException e) {
            throw new IllegalArgumentException("Not a Base64 X.509 EC public key", e);
        }
    }

    public static ECPrivateKey privateKeyFromBase64(String base64Der) {
        try {
            byte[] der = Base64.getDecoder().decode(base64Der.trim());
            return (ECPrivateKey) KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(der));
        } catch (GeneralSecurityException | IllegalArgumentException | ClassCastException e) {
            throw new IllegalArgumentException("Not a Base64 PKCS#8 EC private key", e);
        }
    }

    public static String toBase64(Key key) {
        return Base64.getEncoder().encodeToString(key.getEncoded());
    }
}
```

创建 `aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java`：

```java
// aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java
package com.aiot.common.auth;

public final class InvalidTokenException extends Exception {

    public enum Reason { MALFORMED, UNSUPPORTED_ALGORITHM, UNKNOWN_KEY, BAD_SIGNATURE, EXPIRED, MISSING_CLAIM }

    private final Reason reason;

    public InvalidTokenException(Reason reason) {
        super(reason.name(), null, false, false);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-common -am test -Dtest='DeviceJwtTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java \
  aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java \
  aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java \
  aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java \
  aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java \
  aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java
git diff --cached --check
git commit -m "feat: 产品绑定的设备 JWT"
```

---

### Task 4: Topic 分级与连续确认窗口

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java`

**Interfaces:**
- Consumes: Task 2 的 `IngressPriority`。
- Produces: `IngressTopicClassifier.classify(String)`、`OrderedAckTracker<T>.register(T)` 与 `markPersisted(long)`。

先模拟第二条回调先到。只推进已完成的连续前缀，不能按 Packet ID 数值排序。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IngressTopicClassifierTest {

    private final IngressTopicClassifier classifier = new IngressTopicClassifier();

    @Test
    void routesRepliesToControlAndBackfillToHistory() {
        assertEquals(IngressPriority.CONTROL, classifier.classify("aiot/v1/prod/tbox-01/up/reply"));
        assertEquals(IngressPriority.CONTROL, classifier.classify("aiot/v1/prod/tbox-01/up/reply/readFirmwareVersion"));
        assertEquals(IngressPriority.HISTORY, classifier.classify("aiot/v1/prod/tbox-01/up/history"));
    }

    @Test
    void routesEverythingElseToTelemetry() {
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/telemetry"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/event"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/shadow"));
    }

    @Test
    void doesNotPromoteTopicsThatMerelyEndWithReply() {
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up/event/reply"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify("aiot/v1/prod/tbox-01/up"));
        assertEquals(IngressPriority.TELEMETRY, classifier.classify(null));
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
package com.aiot.broker.session;

import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OrderedAckTrackerTest {

    @Test
    void releasesPubacksStrictlyInReceiveOrderNotPacketIdOrder() {
        OrderedAckTracker<Integer> tracker = new OrderedAckTracker<>(8);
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
        OrderedAckTracker<Integer> tracker = new OrderedAckTracker<>(1);
        tracker.register(10);
        assertThrows(IllegalStateException.class, () -> tracker.register(11));
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='IngressTopicClassifierTest,OrderedAckTrackerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java
package com.aiot.broker.ingress;

import com.aiot.common.model.IngressPriority;

/**
 * 首写 Kafka 之前按授权 Topic 的 type 段分级，不解码载荷。
 * Topic 形如 aiot/v1/{scope}/{endpointId}/up/{type}[/...]。
 */
public final class IngressTopicClassifier {

    private static final int TYPE_SEGMENT = 5;

    public IngressPriority classify(String mqttTopic) {
        if (mqttTopic == null) {
            return IngressPriority.TELEMETRY;
        }
        String[] segments = mqttTopic.split("/", TYPE_SEGMENT + 2);
        if (segments.length <= TYPE_SEGMENT) {
            return IngressPriority.TELEMETRY;
        }
        return switch (segments[TYPE_SEGMENT]) {
            case "reply" -> IngressPriority.CONTROL;
            case "history" -> IngressPriority.HISTORY;
            default -> IngressPriority.TELEMETRY;
        };
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java
package com.aiot.broker.session;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class OrderedAckTracker<T> {

    private final int maxInFlight;
    private long nextRxSeq = 1L;
    private long nextAckSeq = 1L;
    private final Map<Long, T> pending = new HashMap<>();
    private final Map<Long, Boolean> completed = new HashMap<>();

    public OrderedAckTracker(int maxInFlight) {
        if (maxInFlight <= 0) {
            throw new IllegalArgumentException("maxInFlight must be positive");
        }
        this.maxInFlight = maxInFlight;
    }

    public long register(T delivery) {
        if (pending.size() >= maxInFlight) {
            throw new IllegalStateException("In-flight QoS 1 window full: " + maxInFlight);
        }
        long seq = nextRxSeq++;
        pending.put(seq, delivery);
        return seq;
    }

    public List<T> markPersisted(long rxSeq) {
        if (!pending.containsKey(rxSeq)) {
            return List.of();
        }
        completed.put(rxSeq, Boolean.TRUE);
        List<T> ready = new ArrayList<>();
        while (Boolean.TRUE.equals(completed.get(nextAckSeq))) {
            completed.remove(nextAckSeq);
            ready.add(pending.remove(nextAckSeq));
            nextAckSeq++;
        }
        return ready;
    }

    public int inFlightCount() {
        return pending.size();
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='IngressTopicClassifierTest,OrderedAckTrackerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java \
  aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java \
  aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java \
  aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
git diff --cached --check
git commit -m "feat: Topic 分级与连续确认窗口"
```

---

### Task 5: 三个有界 Kafka 发送通道

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java`

**Interfaces:**
- Consumes: Task 1、2 的会话事件、原帧模型及分区键。
- Produces: `KafkaIngressPublisher(String, int)` 实现 `IngressPublisher.publish(RawIngressEvent)` 和 `SessionEventPublisher.publish(SessionEvent)`，分别返回确认信息和完成信号。

每级单独提交、分配容量和 Producer。用可控生产者卡住历史写入，验证控制回执仍能进入自己的通道。排队和等待回调都须处理截止时间，不能用无界队列挪走积压。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.LongStream;

import static com.aiot.common.model.IngressPriority.*;
import static org.junit.jupiter.api.Assertions.*;

class KafkaIngressPublisherTest {

    @Test
    void buildsRealProducerFromItsOwnConfig() {
        // 构造阶段只校验配置，不需要可达的 Kafka
        assertDoesNotThrow(() -> new KafkaIngressPublisher("127.0.0.1:9092", 16).close());
    }

    @Test
    void sendsEventsOfOneSessionInSubmissionOrder() throws Exception {
        MockProducer<String, byte[]> producer = autoCompletingProducer();
        int total = 2_000;
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, total * 2)) {
            List<CompletableFuture<IngressPublisher.PublishReceipt>> receipts = new ArrayList<>();
            for (long rxSeq = 1; rxSeq <= total; rxSeq++) {
                receipts.add(publisher.publish(uplink(rxSeq)));
            }
            CompletableFuture.allOf(receipts.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }

        List<Long> sentRxSeqs = producer.history().stream()
            .map(record -> Long.valueOf(headerText(record, "rxSeq")))
            .toList();
        assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), sentRxSeqs);
    }

    @Test
    void writesUplinkAsRawBytesKeyedByEndpointWithKindHeader() throws Exception {
        MockProducer<String, byte[]> producer = autoCompletingProducer();
        RawIngressEvent event = uplink(1L);
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, 4)) {
            publisher.publish(event).get(5, TimeUnit.SECONDS);
        }

        ProducerRecord<String, byte[]> record = producer.history().getFirst();
        assertEquals("aiot.ingress.telemetry.v1", record.topic());
        assertEquals("prod:tbox-01", record.key());
        assertArrayEquals(event.payload(), record.value());
        assertEquals("uplink", headerText(record, "kind"));
        assertEquals(event.eventId(), IdGenerator.fromBytes(record.headers().lastHeader("eventId").value()));
        assertEquals("aiot/v1/prod/tbox-01/up/telemetry", headerText(record, "mqttTopic"));
        assertEquals("17", headerText(record, "epoch"));
        assertEquals("1", headerText(record, "rxSeq"));
        assertEquals("1", headerText(record, "qos"));
        assertEquals(event.receivedAtUtc().toEpochMilli(), record.timestamp());
        assertEquals(event.productId(), headerText(record, "productId"));
        assertEquals(event.productRevision(), headerText(record, "productRevision"));
        assertEquals(event.connectionId(), IdGenerator.fromBytes(record.headers().lastHeader("connectionId").value()));
    }

    @Test
    void rejectsExpiredEventsBeforeSubmission() {
        var producer = autoCompletingProducer();
        try (var publisher = publisher(TELEMETRY, producer, 4)) {
            var expired = publisher.publish(uplink(1, TELEMETRY, System.nanoTime(), 3));
            assertFailure(TimeoutException.class, expired);
            assertEquals(0, publisher.inFlight());
            assertTrue(producer.history().isEmpty());
        }
    }

    @Test
    void failsFastWithoutSendingWhenInFlightBudgetIsExhausted() {
        var producer = manualProducer();
        try (KafkaIngressPublisher publisher = publisher(TELEMETRY, producer, 3)) {
            var first = publisher.publish(uplink(1L));
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2L)));
            assertFalse(first.isDone());
            assertEquals(1, publisher.inFlight());
        }
    }

    @Test
    void writesSessionEventsToControlTopicOnTheSamePartitionKeyAsUplink() throws Exception {
        var producer = manualProducer();
        var offline = offline();
        try (var publisher = publisher(CONTROL, producer, 4)) {
            CompletableFuture<Void> written = publisher.publish(offline);
            awaitHistorySize(producer, 1);
            assertEquals(1, publisher.inFlight());
            assertFalse(written.isDone());
            assertFailure(IllegalStateException.class, publisher.publish(uplink(1, CONTROL)));
            assertFailure(IllegalStateException.class, publisher.publish(offline));
            producer.completeNext();
            written.get(5, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }

        ProducerRecord<String, byte[]> record = producer.history().getLast();
        assertEquals("aiot.ingress.control.v1", record.topic());
        assertEquals("prod:tbox-01", record.key());
        assertEquals("session", headerText(record, "kind"));
        assertArrayEquals(offline.getEventId().toByteArray(), record.headers().lastHeader("eventId").value());
        assertEquals(offline.getOccurredAtMs(), record.timestamp());
        assertEquals(offline, SessionEvent.parseFrom(record.value()));
    }

    @Test
    void blockedHistoryCannotStarveControlOrTelemetry() throws Exception {
        var history = new BlockingProducer();
        try (var publisher = publisher(HISTORY, history, 4)) {
            var first = publisher.publish(uplink(1, HISTORY));
            assertTrue(history.entered.await(2, TimeUnit.SECONDS));
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2, HISTORY)));
            assertEquals(CONTROL.topicName(), publisher.publish(uplink(3, CONTROL)).get(2, TimeUnit.SECONDS).topic());
            assertEquals(TELEMETRY.topicName(), publisher.publish(uplink(4)).get(2, TimeUnit.SECONDS).topic());
            assertFalse(first.isDone());
            history.resume.countDown();
            assertEquals(HISTORY.topicName(), first.get(2, TimeUnit.SECONDS).topic());
        }
    }

    @Test
    void bytesAreIsolatedEvenWhenCountStillHasRoom() throws Exception {
        var control = manualProducer();
        try (var publisher = new KafkaIngressPublisher(
            p -> p == CONTROL ? control : autoCompletingProducer(), 16, 1024)) {
            var first = publisher.publish(uplink(1, CONTROL, deadline(), 500));
            awaitHistorySize(control, 1);
            assertFailure(IllegalStateException.class, publisher.publish(uplink(2, CONTROL, deadline(), 500)));
            assertFailure(IllegalStateException.class, publisher.publish(offline().toBuilder()
                .setRemoteAddress("x".repeat(600)).build()));
            publisher.publish(uplink(3, HISTORY, deadline(), 500)).get(2, TimeUnit.SECONDS);
            control.completeNext();
            first.get(2, TimeUnit.SECONDS);
            var next = publisher.publish(uplink(4, CONTROL, deadline(), 500));
            awaitHistorySize(control, 2);
            control.completeNext();
            next.get(2, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void removesExpiredQueuedWorkWhileSendIsBlocked() throws Exception {
        var history = new BlockingProducer();
        try (var publisher = publisher(HISTORY, history, 8)) {
            var first = publisher.publish(uplink(1, HISTORY));
            assertTrue(history.entered.await(2, TimeUnit.SECONDS));
            for (int i = 2; i <= 4; i++) {
                assertFailure(TimeoutException.class, publisher.publish(
                    uplink(i, HISTORY, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(60), 3)));
                assertEquals(1, publisher.inFlight());
            }
            var last = publisher.publish(uplink(5, HISTORY));
            history.resume.countDown();
            CompletableFuture.allOf(first, last).get(2, TimeUnit.SECONDS);
            assertEquals(List.of("1", "5"), history.history().stream().map(r -> headerText(r, "rxSeq")).toList());
        }
    }

    @Test
    void lateSuccessCannotConfirmOrReleaseAnotherRecord() throws Exception {
        var control = manualProducer();
        try (var publisher = publisher(CONTROL, control, 4)) {
            var expired = publisher.publish(uplink(1, CONTROL, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300), 3));
            awaitHistorySize(control, 1);
            assertFailure(TimeoutException.class, expired);
            assertEquals(0, publisher.inFlight());
            var second = publisher.publish(offline());
            awaitHistorySize(control, 2);
            control.completeNext();
            assertFailure(TimeoutException.class, expired);
            assertFalse(second.isDone());
            assertEquals(1, publisher.inFlight());
            control.completeNext();
            second.get(2, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void callbackChecksDeadlineEvenIfTimerThreadIsBusy() throws Exception {
        var control = manualProducer();
        var busy = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var publisher = publisher(CONTROL, control, 4)) {
            var first = publisher.publish(uplink(1, CONTROL, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300), 3));
            first.whenComplete((ignored, error) -> {
                busy.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            awaitHistorySize(control, 1);
            assertTrue(busy.await(2, TimeUnit.SECONDS));
            control.completeNext();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
            var late = publisher.publish(uplink(2, CONTROL, deadline, 3));
            awaitHistorySize(control, 2);
            TimeUnit.NANOSECONDS.sleep(deadline - System.nanoTime());
            assertFalse(late.isDone());
            control.completeNext();
            assertFailure(TimeoutException.class, late);
            assertEquals(0, publisher.inFlight());
        } finally {
            release.countDown();
        }
    }

    @Test
    void syncAndAsyncErrorsReturnCapacity() throws Exception {
        var control = manualProducer();
        try (var publisher = publisher(CONTROL, control, 4)) {
            control.sendException = new IllegalArgumentException("send");
            assertFailure(IllegalArgumentException.class, publisher.publish(offline()));
            control.sendException = null;
            var pending = publisher.publish(uplink(1, CONTROL));
            awaitHistorySize(control, 1);
            control.errorNext(new IllegalArgumentException("callback"));
            assertFailure(IllegalArgumentException.class, pending);
            assertEquals(0, publisher.inFlight());
        }
    }

    @Test
    void closeFailsQueuedAndOutstandingRecordsAndClosesAllProducers() throws Exception {
        var control = manualProducer();
        var history = new BlockingProducer();
        var telemetry = autoCompletingProducer();
        var publisher = new KafkaIngressPublisher(p -> switch (p) {
            case CONTROL -> control;
            case TELEMETRY -> telemetry;
            case HISTORY -> history;
        }, 8, 1024);
        var session = publisher.publish(offline());
        awaitHistorySize(control, 1);
        var blocked = publisher.publish(uplink(1, HISTORY));
        assertTrue(history.entered.await(2, TimeUnit.SECONDS));
        var queued = publisher.publish(uplink(2, HISTORY));
        publisher.close();
        publisher.close();
        assertFailure(IllegalStateException.class, session);
        assertTrue(blocked.isCompletedExceptionally());
        assertFailure(IllegalStateException.class, queued);
        assertFailure(IllegalStateException.class, publisher.publish(offline()));
        assertFailure(IllegalStateException.class, publisher.publish(uplink(3)));
        assertEquals(0, publisher.inFlight());
        assertTrue(control.closed() && history.closed() && telemetry.closed());
    }

    @Test
    void producerCloseFailureDoesNotSkipOtherLanes() {
        var control = manualProducer();
        var telemetry = manualProducer();
        control.closeException = new IllegalStateException("close");
        var publisher = new KafkaIngressPublisher(
            p -> p == CONTROL ? control : p == TELEMETRY ? telemetry : autoCompletingProducer(), 4, 1024);
        var pending = publisher.publish(uplink(1));
        assertThrows(IllegalStateException.class, publisher::close);
        assertTrue(telemetry.closed());
        assertTrue(pending.isCompletedExceptionally());
        assertEquals(0, publisher.inFlight());
    }

    private static KafkaIngressPublisher publisher(IngressPriority lane, MockProducer<String, byte[]> producer, int count) {
        return new KafkaIngressPublisher(p -> p == lane ? producer : autoCompletingProducer(), count, 16L << 20);
    }

    private static void assertFailure(Class<? extends Throwable> type, CompletableFuture<?> future) {
        var error = assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
        assertInstanceOf(type, error.getCause());
    }

    private static SessionEvent offline() {
        return SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(SessionEventType.OFFLINE)
            .setScope("prod")
            .setEndpointId("tbox-01")
            .setEpoch(17L)
            .setOccurredAtMs(1_797_000_000_000L)
            .setReason(DisconnectReason.KEEPALIVE_TIMEOUT)
            .build();
    }

    private static class BlockingProducer extends MockProducer<String, byte[]> {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        BlockingProducer() {
            super(true, null, new StringSerializer(), new ByteArraySerializer());
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record, Callback callback) {
            entered.countDown();
            try {
                if (!resume.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("blocked");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return super.send(record, callback);
        }
    }

    private static MockProducer<String, byte[]> manualProducer() {
        return new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static MockProducer<String, byte[]> autoCompletingProducer() {
        return new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static void awaitHistorySize(MockProducer<String, byte[]> producer, int size) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (producer.history().size() < size && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(size, producer.history().size());
    }

    private static String headerText(ProducerRecord<String, byte[]> record, String key) {
        assertNotNull(record.headers().lastHeader(key), key);
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private static RawIngressEvent uplink(long rxSeq) {
        return uplink(rxSeq, TELEMETRY);
    }

    private static RawIngressEvent uplink(long rxSeq, IngressPriority priority) {
        return uplink(rxSeq, priority, deadline(), 3);
    }

    private static long deadline() {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    }

    private static RawIngressEvent uplink(long rxSeq, IngressPriority priority, long deadline, int size) {
        return new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            "prod",
            "tbox-01",
            17L,
            rxSeq,
            priority,
            "aiot/v1/prod/tbox-01/up/" + switch (priority) {
                case CONTROL -> "reply";
                case TELEMETRY -> "telemetry";
                case HISTORY -> "history";
            },
            1,
            false,
            (int) rxSeq,
            Instant.ofEpochMilli(1_797_000_000_000L),
            new byte[size],
            "合成型号", "r17", IdGenerator.nextUuidV7(), deadline
        );
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.model.RawIngressEvent;

import java.util.concurrent.CompletableFuture;

public interface IngressPublisher {

    /** 只有返回的 Future 正常完成才代表 Kafka 已确认写入。 */
    CompletableFuture<PublishReceipt> publish(RawIngressEvent event);

    record PublishReceipt(String topic, int partition, long offset) {}
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java
package com.aiot.broker.ingress;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.PartitionKeys;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.SessionEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * 上行原帧与会话事件的 Kafka 首写。记录头 kind 区分两类记录：uplink 的值是终端原始字节，
 * session 的值是 SessionEvent 的 Protobuf 编码。
 */
public final class KafkaIngressPublisher implements IngressPublisher, SessionEventPublisher, AutoCloseable {

    public static final String KIND_UPLINK = "uplink";
    public static final String KIND_SESSION = "session";

    private final EnumMap<IngressPriority, Lane> lanes = new EnumMap<>(IngressPriority.class);
    private final AtomicBoolean closed = new AtomicBoolean();

    public KafkaIngressPublisher(String bootstrapServers, int maxInFlight) {
        this(p -> new KafkaProducer<>(producerProperties(bootstrapServers, p)), maxInFlight, 16L << 20);
    }

    KafkaIngressPublisher(Function<IngressPriority, Producer<String, byte[]>> factory,
                          int maxInFlight, long byteUnit) {
        if (maxInFlight < 3 || byteUnit <= 0 || byteUnit > Long.MAX_VALUE / 2) {
            throw new IllegalArgumentException("need at least one slot and a byte budget per priority");
        }
        int quarter = Math.max(1, maxInFlight / 4);
        try {
            for (IngressPriority priority : IngressPriority.values()) {
                boolean realtime = priority == IngressPriority.TELEMETRY;
                int count = realtime ? maxInFlight - 2 * quarter : quarter;
                lanes.put(priority, new Lane(priority, count, realtime ? 2 * byteUnit : byteUnit, factory));
            }
        } catch (RuntimeException failure) {
            try {
                close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static Properties producerProperties(String bootstrapServers, IngressPriority priority) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, priority == IngressPriority.TELEMETRY ? 16L << 20 : 8L << 20);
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
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            event.priority().topicName(),
            null,
            event.receivedAtUtc().toEpochMilli(),
            event.partitionKey(),
            event.payload(),
            List.of(
                header("kind", KIND_UPLINK),
                new RecordHeader("eventId", IdGenerator.toBytes(event.eventId())),
                new RecordHeader("connectionId", IdGenerator.toBytes(event.connectionId())),
                header("productId", event.productId()),
                header("productRevision", event.productRevision()),
                header("mqttTopic", event.mqttTopic()),
                header("epoch", Long.toString(event.epoch())),
                header("rxSeq", Long.toString(event.rxSeq())),
                header("qos", Integer.toString(event.qos()))
            )
        );
        return lanes.get(event.priority()).submit(record, event.deadlineNanos());
    }

    /** 每次补偿也须竞争 P0 额度；失败由待发区保留原 eventId 退避重试。 */
    @Override
    public CompletableFuture<Void> publish(SessionEvent event) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            IngressPriority.CONTROL.topicName(),
            null,
            event.getOccurredAtMs(),
            PartitionKeys.of(event.getScope(), event.getEndpointId()),
            event.toByteArray(),
            List.of(
                header("kind", KIND_SESSION),
                new RecordHeader("eventId", event.getEventId().toByteArray())
            )
        );
        return lanes.get(IngressPriority.CONTROL).submit(record, deadline).thenApply(receipt -> null);
    }

    /** 各级排队、提交和等待回调的总条数（含会话事件）。 */
    public int inFlight() {
        return lanes.values().stream().mapToInt(Lane::size).sum();
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        lanes.values().forEach(Lane::stop);
        RuntimeException failure = null;
        for (Lane lane : lanes.values()) {
            try {
                lane.producer.close(Duration.ofSeconds(3));
            } catch (RuntimeException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
    }

    /** 只在本级锁内做记账；send、完成 Future 和关闭 Producer 均不持锁。 */
    private final class Lane {
        final Producer<String, byte[]> producer;
        final ThreadPoolExecutor submitter;
        final ScheduledThreadPoolExecutor timer;
        final int maxCount;
        final long maxBytes;
        final Set<Pending> active = new HashSet<>();
        long usedBytes;

        Lane(IngressPriority priority, int count, long bytes,
             Function<IngressPriority, Producer<String, byte[]>> factory) {
            maxCount = count;
            maxBytes = bytes;
            String prefix = "kafka-ingress-" + priority.name();
            submitter = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(count),
                Thread.ofPlatform().daemon(true).name(prefix + "-submit").factory());
            timer = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon(true).name(prefix + "-timer").factory());
            timer.setRemoveOnCancelPolicy(true);
            producer = factory.apply(priority);
        }

        synchronized int size() {
            return active.size();
        }

        CompletableFuture<PublishReceipt> submit(ProducerRecord<String, byte[]> record, long deadline) {
            // 计算实际键、值和头的字节数，不代表 JVM 对象开销或 Producer 自身缓冲。
            long bytes = (long) record.value().length + record.key().getBytes(StandardCharsets.UTF_8).length;
            for (Header h : record.headers()) {
                bytes += (long) h.key().getBytes(StandardCharsets.UTF_8).length + h.value().length;
            }
            Pending job = new Pending(record, deadline, bytes);
            synchronized (this) {
                if (closed.get()) return CompletableFuture.failedFuture(new IllegalStateException("publisher closed"));
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return CompletableFuture.failedFuture(new TimeoutException("ingress expired"));
                if (active.size() >= maxCount || bytes > maxBytes - usedBytes) {
                    return CompletableFuture.failedFuture(new IllegalStateException("budget exhausted: " + record.topic()));
                }
                active.add(job);
                usedBytes += bytes;
                try {
                    job.timeout = timer.schedule(() -> job.finish(null, null), remaining, TimeUnit.NANOSECONDS);
                    submitter.execute(job);
                } catch (RuntimeException rejected) {
                    // 尚未返回 Future，无外部完成回调。
                    job.finish(null, rejected);
                }
            }
            return job.promise;
        }

        void stop() {
            List<Pending> pending;
            synchronized (this) {
                submitter.getQueue().clear();
                pending = List.copyOf(active);
            }
            // 先完成阻塞中的 send 对应的 Future，再中断提交线程。
            pending.forEach(job -> job.finish(null, null));
            submitter.shutdownNow();
            timer.shutdownNow();
        }

        final class Pending implements Runnable {
            final CompletableFuture<PublishReceipt> promise = new CompletableFuture<>();
            final long deadline;
            final long bytes;
            ProducerRecord<String, byte[]> record;
            ScheduledFuture<?> timeout;

            Pending(ProducerRecord<String, byte[]> record, long deadline, long bytes) {
                this.record = record;
                this.deadline = deadline;
                this.bytes = bytes;
            }

            @Override
            public void run() {
                ProducerRecord<String, byte[]> sending;
                synchronized (Lane.this) {
                    sending = record;
                    record = null; // 回调不再持有原帧
                }
                if (sending == null) return;
                if (closed.get() || deadline - System.nanoTime() <= 0) {
                    finish(null, null);
                    return;
                }
                try {
                    producer.send(sending, this::finish);
                } catch (RuntimeException error) {
                    finish(null, error);
                }
            }

            void finish(RecordMetadata metadata, Exception error) {
                synchronized (Lane.this) {
                    // 只有一个路径有权释放额度；迟到回调不再操作 Future。
                    if (!active.remove(this)) return;
                    if (record != null) {
                        submitter.remove(this);
                        record = null;
                    }
                    if (timeout != null) timeout.cancel(false);
                    usedBytes -= bytes;
                }
                if (closed.get()) error = new IllegalStateException("publisher closed");
                else if (deadline - System.nanoTime() <= 0) error = new TimeoutException("ingress expired");
                else if (error == null && metadata == null) error = new IllegalStateException("missing Kafka metadata");
                if (error != null) promise.completeExceptionally(error);
                else promise.complete(new PublishReceipt(metadata.topic(), metadata.partition(), metadata.offset()));
            }
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java
package com.aiot.broker.ingress;

import com.aiot.contract.v1.SessionEvent;

import java.util.concurrent.CompletableFuture;

public interface SessionEventPublisher {

    CompletableFuture<Void> publish(SessionEvent event);
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 14, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java \
  aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java \
  aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java \
  aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
git diff --cached --check
git commit -m "feat: 三个有界 Kafka 发送通道"
```

---

### Task 6: 连接归属、条件注销与未知写补偿

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java`

**Interfaces:**
- Consumes: Task 2 的 `SessionKey` 和每次连接的 UUID。
- Produces: `SessionDirectory.register(SessionKey, UUID)`、`unregister(SessionKey, long, UUID)`；`RedisSessionDirectory`、`RedisKeys`、`NodeIdentity`。

用真实 Valkey 验证新旧连接代次相同也不会互删，注册写入后丢回包不留下永久假在线。区分本节点的失败清理和计划 2 的全集群对账。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.SessionKey;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisSessionDirectoryTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    private static final NodeIdentity NODE_A = new NodeIdentity("broker-a", "boot-a1");
    private static final NodeIdentity NODE_B = new NodeIdentity("broker-b", "boot-b1");
    private static final SessionKey KEY = new SessionKey("prod", "tbox-017");
    private static final String HASH = RedisKeys.session(KEY);
    private static final String NODE_SET = RedisKeys.nodeSessions(NODE_A);

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    private SessionDirectory nodeA;
    private SessionDirectory nodeB;
    private final UUID connectionId = IdGenerator.nextUuidV7();
    private final UUID successorId = IdGenerator.nextUuidV7();

    @BeforeAll
    static void connect() {
        client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        connection = client.connect();
        redis = connection.sync();
    }

    @AfterAll
    static void disconnect() {
        connection.close();
        client.shutdown();
    }

    @BeforeEach
    void setUp() {
        redis.flushall();
        nodeA = new RedisSessionDirectory(connection.async(), NODE_A);
        nodeB = new RedisSessionDirectory(connection.async(), NODE_B);
    }

    @Test
    void firstRegistrationPointsDirectoryToThisNodeWithoutPreviousOwner() throws Exception {
        Registration registration = await(nodeA.register(KEY, connectionId));

        assertFalse(registration.hadPreviousOwner());
        assertEquals("", registration.previousConnectionId());
        assertTrue(registration.epoch() > 0);
        assertEquals(
            Map.of("epoch", Long.toString(registration.epoch()), "node", "broker-a", "boot", "boot-a1",
                "connectionId", connectionId.toString()),
            redis.hgetall("aiot:session:prod:tbox-017")
        );
        assertTrue(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
    }

    @Test
    void takeoverFromAnotherNodeIncreasesEpochAndReturnsPreviousOwner() throws Exception {
        Registration first = await(nodeA.register(KEY, connectionId));
        Registration second = await(nodeB.register(KEY, successorId));

        assertTrue(second.epoch() > first.epoch());
        assertEquals("broker-a", second.previousNodeId());
        assertEquals("boot-a1", second.previousBootId());
        assertEquals(connectionId.toString(), second.previousConnectionId());
        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void epochsIncreaseWhileDirectoryHistoryIsContinuous() throws Exception {
        long previous = 0;
        for (int i = 0; i < 200; i++) {
            long epoch = await(nodeA.register(KEY, IdGenerator.nextUuidV7())).epoch();
            assertTrue(epoch > previous, "epoch must strictly increase");
            previous = epoch;
        }
    }

    @Test
    void staleUnregisterFromOldConnectionKeepsNewerRegistration() throws Exception {
        Registration old = await(nodeA.register(KEY, connectionId));
        Registration current = await(nodeB.register(KEY, successorId));

        assertFalse(await(nodeA.unregister(KEY, old.epoch(), connectionId)));

        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertEquals(Long.toString(current.epoch()), redis.hget("aiot:session:prod:tbox-017", "epoch"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void unregisterRejectsAnySingleMismatchedOwnerField() throws Exception {
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var otherBoot = new RedisSessionDirectory(connection.async(), new NodeIdentity("broker-a", "boot-a2"));
        var otherNode = new RedisSessionDirectory(connection.async(), new NodeIdentity("broker-b", "boot-a1"));

        assertFalse(await(otherNode.unregister(KEY, epoch, connectionId)));
        assertFalse(await(otherBoot.unregister(KEY, epoch, connectionId)));
        assertFalse(await(nodeA.unregister(KEY, epoch - 1, connectionId)));
        assertFalse(await(nodeA.unregister(KEY, epoch, successorId)));
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void matchingUnregisterClearsOwnerButKeepsEpochForTheNextConnection() throws Exception {
        Registration first = await(nodeA.register(KEY, connectionId));

        assertTrue(await(nodeA.unregister(KEY, first.epoch(), connectionId)));
        assertFalse(await(nodeA.unregister(KEY, first.epoch(), connectionId)));

        assertEquals(Map.of("epoch", Long.toString(first.epoch())), redis.hgetall("aiot:session:prod:tbox-017"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        Registration next = await(nodeA.register(KEY, successorId));
        assertFalse(next.hadPreviousOwner());
        assertTrue(next.epoch() > first.epoch());
    }

    @Test
    void lateUnregisterCannotRemoveSuccessorWithTheSameEpochOnTheSameBoot() throws Exception {
        // 回滚到相同的历史快照，确保两次注册分配的 epoch 相等，不依赖机器时钟。
        String snapshot = "4000000000000";
        redis.hset(HASH, "epoch", snapshot);
        Registration old = await(nodeA.register(KEY, connectionId));
        redis.del(HASH);
        redis.hset(HASH, "epoch", snapshot);
        Registration current = await(nodeA.register(KEY, successorId));

        assertEquals(old.epoch(), current.epoch());
        assertFalse(await(nodeA.unregister(KEY, old.epoch(), connectionId)));
        assertEquals(successorId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void lostRegistrationReplyFailsAndAutomaticallyCleansTheWrittenOwner() {
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger()), NODE_A);
        assertLostReply(directory);

        assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void failedCompensationIsRetriedOncePerReconciliationUntilItSucceeds() {
        var blocked = new AtomicInteger(2);
        var directory = new RedisSessionDirectory(lostReply(blocked), NODE_A);
        assertLostReply(directory);
        assertEquals(1, blocked.get());
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));

        directory.reconcile();
        assertEquals(0, blocked.get());
        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        directory.reconcile();
        assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void retryAfterLostReplyCannotDeleteTheNextConnectionOnTheSameBoot() throws Exception {
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(1)), NODE_A);
        assertLostReply(directory);
        Registration current = await(nodeA.register(KEY, successorId));
        assertEquals(connectionId.toString(), current.previousConnectionId());

        directory.reconcile();
        assertEquals(successorId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    @Test
    void failedUnregisterIsRetriedWhileTheNodeIsStillOnline() throws Exception {
        redis.set(RedisKeys.nodeHeartbeat(NODE_A.nodeId()), NODE_A.bootId());
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(2)), NODE_A);
        assertThrows(ExecutionException.class, () -> await(directory.unregister(KEY, epoch, connectionId)));
        directory.reconcile(); // 仍断网
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
        directory.reconcile();

        assertEquals(Map.of("epoch", Long.toString(epoch)), redis.hgetall(HASH));
        assertFalse(redis.sismember(NODE_SET, KEY.canonicalKey()));
        assertEquals(NODE_A.bootId(), redis.get(RedisKeys.nodeHeartbeat(NODE_A.nodeId())));
    }

    @Test
    void retriedUnregisterStillRequiresTheOriginalEpoch() throws Exception {
        long epoch = await(nodeA.register(KEY, connectionId)).epoch();
        var directory = new RedisSessionDirectory(lostReply(new AtomicInteger(1)), NODE_A);
        assertThrows(ExecutionException.class, () -> await(directory.unregister(KEY, epoch, connectionId)));
        redis.hincrby(HASH, "epoch", 1);
        directory.reconcile();

        assertEquals(connectionId.toString(), redis.hget(HASH, "connectionId"));
        assertTrue(redis.sismember(NODE_SET, KEY.canonicalKey()));
    }

    private void assertLostReply(SessionDirectory directory) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> await(directory.register(KEY, connectionId)));
        assertInstanceOf(RedisCommandTimeoutException.class, failure.getCause());
    }

    /** 在真实 EVAL 成功后丢掉注册回包；可再阻断清理请求，模拟随后的短暂断网。 */
    @SuppressWarnings("unchecked")
    private static RedisAsyncCommands<String, String> lostReply(AtomicInteger blockedCleanups) {
        return (RedisAsyncCommands<String, String>) Proxy.newProxyInstance(
            RedisAsyncCommands.class.getClassLoader(), new Class<?>[]{RedisAsyncCommands.class},
            (proxy, method, args) -> {
                if (method.getName().equals("eval") && args[1] == ScriptOutputType.MULTI) {
                    var result = new AsyncCommand<>(new Command<>(CommandType.EVAL, null));
                    var real = (CompletionStage<?>) method.invoke(connection.async(), args);
                    real.whenComplete((reply, error) -> result.completeExceptionally(
                        error != null ? error : new RedisCommandTimeoutException("registration reply lost")));
                    return result;
                }
                if (blockedCleanups.get() > 0) {
                    // 覆盖提交时直接抛错和命令异步失败两种断网路径。
                    if (blockedCleanups.decrementAndGet() > 0) {
                        throw new IllegalStateException("cleanup unavailable");
                    }
                    var failed = new AsyncCommand<>(new Command<>(CommandType.EVAL, null));
                    failed.completeExceptionally(new RedisCommandTimeoutException("cleanup timeout"));
                    return failed;
                }
                return method.invoke(connection.async(), args);
            }
        );
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java
package com.aiot.broker.cluster;

import java.util.Objects;

/** nodeId 在重启间保持不变（如 Pod 名），bootId 每次进程启动重新生成，用来识别节点重启。 */
public record NodeIdentity(String nodeId, String bootId) {
    public NodeIdentity {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(bootId, "bootId");
        if (nodeId.isBlank() || nodeId.contains(":") || bootId.isBlank() || bootId.contains(":")) {
            throw new IllegalArgumentException("nodeId and bootId must be non-blank and must not contain ':'");
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.common.model.SessionKey;

/** Broker 与平台共用的 Redis 键约定。会话目录要求 Redis 为主从加自动故障切换，不使用 Redis Cluster。 */
public final class RedisKeys {

    /** Set：成员为 nodeId:bootId，登记所有出现过的节点启动实例。 */
    public static final String NODES = "aiot:nodes";
    /** Hash：kid -> Base64(X.509 SubjectPublicKeyInfo)。 */
    public static final String JWT_KEYS = "aiot:jwt:keys";
    /** Sorted Set：成员为 e:{endpointId} 或 j:{jti}，分值为失效时间的 UTC 毫秒。 */
    public static final String JWT_REVOKED = "aiot:jwt:revoked";

    private RedisKeys() {}

    /** Hash：epoch、node、boot、connectionId（UUID 字符串）。断连后只保留 epoch。 */
    public static String session(SessionKey key) {
        return "aiot:session:" + key.canonicalKey();
    }

    /** String：值为 bootId，带过期时间。 */
    public static String nodeHeartbeat(String nodeId) {
        return "aiot:node:" + nodeId + ":hb";
    }

    /** Set：该节点本次启动持有的会话键。与 register 脚本内拼接的键必须一致。 */
    public static String nodeSessions(NodeIdentity node) {
        return "aiot:node:" + node.nodeId() + ":" + node.bootId() + ":sessions";
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.common.model.SessionKey;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

public final class RedisSessionDirectory implements SessionDirectory {

    private static final Logger log = LoggerFactory.getLogger(RedisSessionDirectory.class);

    // epoch 只在历史连续时递增，丢写后可能重复或变小。所有脚本共用：
    // KEYS = 会话 Hash、本启动实例的会话集合；ARGV = node、boot、会话键、connectionId。
    private static final String REGISTER = """
        local t = redis.call('TIME')
        local nowMs = t[1] * 1000 + math.floor(t[2] / 1000)
        local old = redis.call('HMGET', KEYS[1], 'node', 'boot', 'connectionId', 'epoch')
        local epoch = math.max(tonumber(old[4] or '0') + 1, nowMs)
        if old[1] and old[2] then
          redis.call('SREM', 'aiot:node:' .. old[1] .. ':' .. old[2] .. ':sessions', ARGV[3])
        end
        redis.call('HSET', KEYS[1], 'epoch', string.format('%.0f', epoch),
                   'node', ARGV[1], 'boot', ARGV[2], 'connectionId', ARGV[4])
        redis.call('SADD', KEYS[2], ARGV[3])
        return {epoch, old[1] or '', old[2] or '', old[3] or ''}
        """;

    // 正常注销必须比较 ARGV[5] 的 epoch；仅丢回包补偿不知道 epoch，按唯一建连令牌清理。
    private static final String REMOVE = """
        local owner = redis.call('HMGET', KEYS[1], 'node', 'boot', 'connectionId', 'epoch')
        if owner[1] ~= ARGV[1] or owner[2] ~= ARGV[2] or owner[3] ~= ARGV[4]
           or (ARGV[5] ~= '' and owner[4] ~= ARGV[5]) then
          return 0
        end
        redis.call('HDEL', KEYS[1], 'node', 'boot', 'connectionId')
        redis.call('SREM', KEYS[2], ARGV[3])
        return 1
        """;

    private record Cleanup(SessionKey key, String connectionId, String epoch) {}

    private static final int MAX_REGISTRATIONS = 4096;
    private static final int MAX_DISCONNECTS = 65536;
    private static final int RECONCILE_BATCH = 64;
    // 写入前预留注册补偿位置；新建连洪峰不能挤占存量连接的注销重试配额。
    private final Semaphore registrations = new Semaphore(MAX_REGISTRATIONS);
    private final Semaphore disconnects = new Semaphore(MAX_DISCONNECTS);
    private final ArrayBlockingQueue<Cleanup> pending = new ArrayBlockingQueue<>(MAX_REGISTRATIONS + MAX_DISCONNECTS);
    private final RedisAsyncCommands<String, String> redis;
    private final NodeIdentity self;
    private final String nodeSessionsKey;

    public RedisSessionDirectory(RedisAsyncCommands<String, String> redis, NodeIdentity self) {
        this.redis = redis;
        this.self = self;
        this.nodeSessionsKey = RedisKeys.nodeSessions(self);
    }

    @Override
    public CompletionStage<Registration> register(SessionKey key, UUID connectionId) {
        Cleanup attempt = new Cleanup(key, connectionId.toString(), "");
        if (!registrations.tryAcquire()) {
            return CompletableFuture.failedFuture(new RejectedExecutionException("directory reconciliation backlog full"));
        }
        CompletionStage<Registration> registration;
        try {
            registration = redis.<List<Object>>eval(
                REGISTER, ScriptOutputType.MULTI, new String[]{RedisKeys.session(key), nodeSessionsKey},
                self.nodeId(), self.bootId(), key.canonicalKey(), attempt.connectionId()
            ).thenApply(reply -> new Registration((Long) reply.get(0), (String) reply.get(1),
                (String) reply.get(2), (String) reply.get(3)));
        } catch (RuntimeException failure) {
            registration = CompletableFuture.failedFuture(failure);
        }
        return registration.whenComplete((result, error) -> {
            if (error == null) {
                registrations.release();
            } else {
                remove(attempt, true);
            }
        }).toCompletableFuture().minimalCompletionStage();
    }

    @Override
    public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId) {
        return remove(new Cleanup(key, connectionId.toString(), Long.toString(epoch)), false);
    }

    private CompletionStage<Boolean> remove(Cleanup attempt, boolean reserved) {
        CompletionStage<Boolean> removal;
        try {
            removal = redis.<Long>eval(
                REMOVE, ScriptOutputType.INTEGER, new String[]{RedisKeys.session(attempt.key()), nodeSessionsKey},
                self.nodeId(), self.bootId(), attempt.key().canonicalKey(), attempt.connectionId(), attempt.epoch()
            ).thenApply(removed -> removed == 1L);
        } catch (RuntimeException failure) {
            removal = CompletableFuture.failedFuture(failure);
        }
        return removal.whenComplete((removed, error) -> {
            if (error != null) {
                if (reserved || disconnects.tryAcquire()) {
                    pending.add(attempt);
                } else {
                    log.error("Disconnect retry backlog full; owner requires reconciliation: {}", attempt, error);
                }
            } else if (reserved) {
                // 已清理或归属已变更，均无需重试。
                (attempt.epoch().isEmpty() ? registrations : disconnects).release();
            }
        }).toCompletableFuture().minimalCompletionStage();
    }

    /** 由 Broker 定期调用。先取出一批再异步重试，避免断网时在同一轮反复处理同一令牌。 */
    public void reconcile() {
        var batch = new ArrayList<Cleanup>(RECONCILE_BATCH);
        pending.drainTo(batch, RECONCILE_BATCH);
        batch.forEach(attempt -> remove(attempt, true));
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java
package com.aiot.broker.directory;

import com.aiot.common.model.SessionKey;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

/** 会话目录只在建连和断连时写，不逐连接续期。所有方法不得阻塞调用线程。 */
public interface SessionDirectory {

    /** 调用前为本次建连生成唯一 UUIDv7。注册失败由目录按本次令牌补偿，不重放注册。 */
    CompletionStage<Registration> register(SessionKey key, UUID connectionId);

    /** 仅 nodeId、bootId、epoch、connectionId 全部匹配才清除归属。 */
    CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId);

    /** previousNodeId 为空串表示建连前目录中没有归属。 */
    record Registration(long epoch, String previousNodeId, String previousBootId, String previousConnectionId) {
        public Registration(long epoch, String previousNodeId, String previousBootId) {
            this(epoch, previousNodeId, previousBootId, "");
        }

        public boolean hadPreviousOwner() {
            return !previousNodeId.isEmpty();
        }
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 12, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java \
  aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java \
  aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java \
  aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java \
  aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
git diff --cached --check
git commit -m "feat: 连接归属、条件注销与未知写补偿"
```

---

### Task 7: 节点心跳、吊销名单与公钥轮换

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java`

**Interfaces:**
- Consumes: Task 3 的验签器，Task 6 的节点身份与键名。
- Produces: `NodeRegistry.beat()` 与 `resign()`、`RevocationCache.refresh()`、`isRevoked(String, String)`、`JwtKeyRefresher.refresh()`。

节点名可能重用，旧进程停机不能清除新启动实例的心跳。名单按周期同步，周期不等于故障时的最大传播时延。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java
package com.aiot.broker.cluster;

import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class ClusterSyncTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    private static final Instant NOW = Instant.parse("2026-12-17T00:00:00Z");

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    @BeforeAll
    static void connect() {
        client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        connection = client.connect();
        redis = connection.sync();
    }

    @AfterAll
    static void disconnect() {
        connection.close();
        client.shutdown();
    }

    @BeforeEach
    void setUp() {
        redis.flushall();
    }

    @Test
    void heartbeatKeepsOneExpiringKeyPerNodeAndDetectsItsLoss() throws Exception {
        NodeRegistry registry = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15));

        assertTrue(await(registry.beat()));
        assertEquals("boot-a1", redis.get("aiot:node:broker-a:hb"));
        long ttlMs = redis.pttl("aiot:node:broker-a:hb");
        assertTrue(ttlMs > 10_000 && ttlMs <= 15_000, "unexpected ttl " + ttlMs);
        assertTrue(redis.sismember("aiot:nodes", "broker-a:boot-a1"));
        assertTrue(await(registry.beat()));

        redis.del("aiot:node:broker-a:hb");
        assertFalse(await(registry.beat()), "a missing heartbeat must be reported");
        assertTrue(await(registry.beat()));

        assertEquals(1L, await(registry.resign()));
        assertNull(redis.get("aiot:node:broker-a:hb"));
    }

    @Test
    void lateResignationCannotDeleteTheNextBootsHeartbeat() throws Exception {
        NodeRegistry old = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15));
        NodeRegistry current = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a2"), Duration.ofSeconds(15));
        await(old.beat());
        await(current.beat());

        assertEquals(0L, await(old.resign()));
        assertEquals("boot-a2", redis.get("aiot:node:broker-a:hb"));
        assertTrue(redis.pttl("aiot:node:broker-a:hb") > 0);
        assertEquals(1L, await(current.resign()));
        assertEquals(0L, await(current.resign()));
    }

    @Test
    void restartedNodeDoesNotMistakeThePreviousBootForItsOwnHeartbeat() throws Exception {
        NodeRegistry previousBoot = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a1"), Duration.ofSeconds(15));
        NodeRegistry currentBoot = new NodeRegistry(connection.async(), new NodeIdentity("broker-a", "boot-a2"), Duration.ofSeconds(15));
        await(previousBoot.beat());

        assertTrue(await(currentBoot.beat()));
        assertEquals("boot-a2", redis.get("aiot:node:broker-a:hb"));
        assertFalse(await(previousBoot.beat()));
    }

    @Test
    void revocationCacheHoldsOnlyEntriesThatHaveNotExpired() throws Exception {
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(3600).toEpochMilli(), "e:tbox-disabled");
        redis.zadd("aiot:jwt:revoked", NOW.plusSeconds(3600).toEpochMilli(), "j:jti-stolen");
        redis.zadd("aiot:jwt:revoked", NOW.minusSeconds(1).toEpochMilli(), "e:tbox-expired-entry");
        RevocationCache cache = new RevocationCache(connection.async(), Clock.fixed(NOW, ZoneOffset.UTC));

        assertFalse(cache.isRevoked("tbox-disabled", "any"), "nothing is revoked before the first refresh");
        assertEquals(2, await(cache.refresh()));

        assertTrue(cache.isRevoked("tbox-disabled", "any"));
        assertTrue(cache.isRevoked("tbox-ok", "jti-stolen"));
        assertFalse(cache.isRevoked("tbox-expired-entry", "any"));
        assertFalse(cache.isRevoked("tbox-ok", "jti-ok"));
    }

    @Test
    void jwtKeyRefresherLoadsPublishedKeysAndKeepsThemWhenTheHashDisappears() throws Exception {
        KeyPair keyPair = newKeyPair();
        redis.hset("aiot:jwt:keys", "k1", EcKeys.toBase64(keyPair.getPublic()));
        redis.hset("aiot:jwt:keys", "broken", "not-a-key");
        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        JwtKeyRefresher refresher = new JwtKeyRefresher(connection.async(), verifier);
        DeviceClaims claims = new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", NOW.plusSeconds(60));
        String token = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate()).issue(claims);

        assertEquals(1, await(refresher.refresh()));
        assertEquals(claims, verifier.verify(token, NOW));

        redis.del("aiot:jwt:keys");
        assertEquals(0, await(refresher.refresh()));
        assertEquals(claims, verifier.verify(token, NOW));
    }

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='ClusterSyncTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.auth.EcKeys;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.interfaces.ECPublicKey;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionStage;

/** 把 Redis 中发布的 JWT 公钥同步到验签器的内存表，验签本身不访问 Redis。 */
public final class JwtKeyRefresher {

    private static final Logger log = LoggerFactory.getLogger(JwtKeyRefresher.class);

    private final RedisAsyncCommands<String, String> redis;
    private final DeviceJwtVerifier verifier;

    public JwtKeyRefresher(RedisAsyncCommands<String, String> redis, DeviceJwtVerifier verifier) {
        this.redis = redis;
        this.verifier = verifier;
    }

    public CompletionStage<Integer> refresh() {
        return redis.hgetall(RedisKeys.JWT_KEYS).thenApply(published -> {
            Map<String, ECPublicKey> keys = new HashMap<>();
            published.forEach((kid, base64Der) -> {
                try {
                    keys.put(kid, EcKeys.publicKeyFromBase64(base64Der));
                } catch (IllegalArgumentException e) {
                    log.warn("Ignoring unparsable JWT public key kid={}", kid);
                }
            });
            // 读到空表多半是 Redis 数据丢失，保留现有公钥，避免全网终端同时无法建连
            if (!keys.isEmpty()) {
                verifier.replaceKeys(keys);
            }
            return keys.size();
        });
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

/** 节点级心跳：每个 Broker 实例只维护一个带过期时间的键，不按连接续期。 */
public final class NodeRegistry {

    private static final String RESIGN = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
          return redis.call('DEL', KEYS[1])
        end
        return 0
        """;

    private final RedisAsyncCommands<String, String> redis;
    private final NodeIdentity self;
    private final Duration ttl;
    private volatile boolean announced;

    public NodeRegistry(RedisAsyncCommands<String, String> redis, NodeIdentity self, Duration ttl) {
        this.redis = redis;
        this.self = self;
        this.ttl = ttl;
    }

    /**
     * 刷新心跳。返回 false 表示上一次写入的心跳已不在 Redis 中（过期或数据丢失），
     * 此时目录中本节点的会话条目可能已被视为离线。
     */
    public CompletionStage<Boolean> beat() {
        boolean first = !announced;
        return redis.setGet(RedisKeys.nodeHeartbeat(self.nodeId()), self.bootId(), SetArgs.Builder.px(ttl.toMillis()))
            .thenCompose(previous -> redis.sadd(RedisKeys.NODES, self.nodeId() + ":" + self.bootId())
                .thenApply(added -> {
                    announced = true;
                    return first || self.bootId().equals(previous);
                }));
    }

    /** 原子删除本次启动的心跳；迟到的退出不能使新进程离线。 */
    public CompletionStage<Long> resign() {
        return redis.eval(RESIGN, ScriptOutputType.INTEGER,
            new String[]{RedisKeys.nodeHeartbeat(self.nodeId())}, self.bootId());
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.Range;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Clock;
import java.util.Set;
import java.util.concurrent.CompletionStage;

/** 吊销名单的本地内存副本。建连时只查内存；Redis 不可用时沿用上一次同步的结果。 */
public final class RevocationCache implements RevocationCheck {

    private final RedisAsyncCommands<String, String> redis;
    private final Clock clock;
    private volatile Set<String> revoked = Set.of();

    public RevocationCache(RedisAsyncCommands<String, String> redis, Clock clock) {
        this.redis = redis;
        this.clock = clock;
    }

    public CompletionStage<Integer> refresh() {
        Range<Long> notYetExpired = Range.from(Range.Boundary.excluding(clock.millis()), Range.Boundary.unbounded());
        return redis.zrangebyscore(RedisKeys.JWT_REVOKED, notYetExpired).thenApply(members -> {
            revoked = Set.copyOf(members);
            return members.size();
        });
    }

    @Override
    public boolean isRevoked(String endpointId, String jti) {
        Set<String> snapshot = revoked;
        return snapshot.contains("e:" + endpointId) || snapshot.contains("j:" + jti);
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java
package com.aiot.broker.cluster;

public interface RevocationCheck {

    boolean isRevoked(String endpointId, String jti);
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='ClusterSyncTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java \
  aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java \
  aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java \
  aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java \
  aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java
git diff --cached --check
git commit -m "feat: 节点心跳、吊销名单与公钥轮换"
```

---

### Task 8: 上下线事件待发与重放

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/outbox/RedisSessionOutbox.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/outbox/RedisSessionOutboxTest.java`

**Interfaces:**
- Consumes: Task 1 的 `SessionEvent`、Task 5 的 `SessionEventPublisher` 及异步 Redis 客户端。
- Produces: `RedisSessionOutbox(redis, target, capacity)`、`accepting()`、`publish(SessionEvent)`、`drain()`。

只把会话元数据放入 Redis；Kafka 超时或节点退出后保留待发项。测试坚持同一事件重放使用相同的 `eventId`，不能用新 UUID 掩盖重复。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/outbox/RedisSessionOutboxTest.java`：

```java
package com.aiot.broker.outbox;

import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static com.aiot.contract.v1.SessionEventType.OFFLINE;
import static com.aiot.contract.v1.SessionEventType.ONLINE;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisSessionOutboxTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);
    private static final String DUE = "aiot:{session-outbox}:due";
    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    @BeforeAll
    static void connect() {
        client = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
        connection = client.connect();
        redis = connection.sync();
    }

    @BeforeEach
    void reset() {
        redis.flushdb();
    }

    @AfterAll
    static void close() {
        connection.close();
        client.shutdown();
    }

    @Test
    void registersBeforeSendingAndDrainWaitsForOutstandingAcknowledgements() throws Exception {
        var ack = new CompletableFuture<Void>();
        var started = new CompletableFuture<Long>();
        List<SessionEvent> sent = new CopyOnWriteArrayList<>();
        var outbox = new RedisSessionOutbox(connection.async(), event -> {
            sent.add(event);
            started.complete(redis.zcard(DUE));
            return ack;
        }, 4);
        var online = event(1, ONLINE);
        var offline = event(2, OFFLINE);
        var first = outbox.publish(online);
        var last = outbox.publish(offline);
        var draining = outbox.drain();
        await(first);
        await(last);
        assertTrue(await(started) >= 1);
        assertEquals(2, redis.zcard(DUE));
        assertFalse(draining.toCompletableFuture().isDone());
        ack.complete(null);
        await(draining);
        assertEquals(List.of(online, offline), sent);
        assertEquals(0, redis.dbsize());
    }

    @Test
    void blockedTargetSubmissionDoesNotStallOtherEndpoints() throws Exception {
        var release = new CountDownLatch(1);
        var blocked = new CompletableFuture<Void>();
        var unrelated = new CompletableFuture<Void>();
        var outbox = new RedisSessionOutbox(connection.async(), event -> {
            if (event.getEndpointId().equals("sensor")) {
                blocked.complete(null);
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return CompletableFuture.failedFuture(e);
                }
            } else {
                unrelated.complete(null);
            }
            return completedFuture(null);
        }, 4);
        try {
            await(outbox.publish(event(1, ONLINE)));
            await(blocked);
            await(outbox.publish(event(2, ONLINE).toBuilder().setEndpointId("other").build()));
            await(unrelated);
        } finally {
            release.countDown();
            await(outbox.drain());
        }
        assertEquals(0, redis.dbsize());
    }

    @Test
    void retainsOriginalEventAndBacksOffAfterFailure() throws Exception {
        List<SessionEvent> sent = new CopyOnWriteArrayList<>();
        var outbox = new RedisSessionOutbox(connection.async(), event -> {
            sent.add(event);
            return sent.size() == 1 ? CompletableFuture.failedFuture(new IllegalStateException("unavailable"))
                    : completedFuture(null);
        }, 4);
        var online = event(1, ONLINE);
        await(outbox.publish(online));
        await(outbox.drain());
        assertEquals(List.of(online), sent);
        assertEquals(1, redis.zcard(DUE));
        String id = redis.zrange(DUE, 0, 0).getFirst();
        assertEquals("1", redis.hget("aiot:{session-outbox}:failures", id));
        assertTrue(redis.zscore(DUE, id) - redis.zscore("aiot:{session-outbox}:created", id) >= 1000);
        await(outbox.publish(online));
        await(outbox.drain());
        assertEquals(List.of(online), sent);
        // 用服务端的到期分数推进重试，不在测试中等待真实退避。
        expireOnlyLease();
        await(outbox.drain());
        assertEquals(List.of(online, online), sent);
        assertEquals(0, redis.dbsize());
    }

    @Test
    void anotherBrokerTakesExpiredLeaseAndIgnoresLateAckFromPreviousOwner() throws Exception {
        var oldAck = new CompletableFuture<Void>();
        var previous = new RedisSessionOutbox(connection.async(), event -> oldAck, 4);
        var online = event(1, ONLINE);
        await(previous.publish(online));
        try (var other = client.connect()) {
            var newAck = new CompletableFuture<Void>();
            var replay = new CompletableFuture<SessionEvent>();
            var replacement = new RedisSessionOutbox(other.async(), event -> {
                replay.complete(event);
                return newAck;
            }, 4);
            await(replacement.drain());
            assertFalse(replay.isDone());
            expireOnlyLease();
            var draining = replacement.drain();
            assertEquals(online, await(replay));
            oldAck.complete(null);
            await(previous.drain());
            assertEquals(1, redis.zcard(DUE));
            newAck.complete(null);
            await(draining);
            assertEquals(0, redis.dbsize());
        }
    }

    @Test
    void duplicateRegistrationDoesNotConsumeClosingSpaceOrBypassCapacity() throws Exception {
        var ack = new CompletableFuture<Void>();
        List<SessionEvent> sent = new CopyOnWriteArrayList<>();
        var outbox = new RedisSessionOutbox(connection.async(), event -> {
            sent.add(event);
            return ack;
        }, 4);
        assertTrue(await(outbox.accepting()));
        await(outbox.publish(event(1, ONLINE)));
        await(outbox.publish(event(2, ONLINE)));
        assertFalse(await(outbox.accepting()));
        assertThrows(ExecutionException.class, () -> await(outbox.publish(event(3, ONLINE))));
        await(outbox.publish(event(4, OFFLINE)));
        await(outbox.publish(event(5, OFFLINE)));
        await(outbox.publish(event(1, ONLINE)));
        assertThrows(ExecutionException.class, () -> await(outbox.publish(event(6, OFFLINE))));
        assertEquals(4, redis.zcard(DUE));
        ack.complete(null);
        await(outbox.drain());
        assertEquals(4, sent.size());
        assertTrue(await(outbox.accepting()));
        assertEquals(0, redis.dbsize());
    }

    @Test
    void concurrentBrokersCannotBothTakeTheLastOnlineSlot() throws Exception {
        var ack = new CompletableFuture<Void>();
        try (var other = client.connect()) {
            var left = new RedisSessionOutbox(connection.async(), event -> ack, 2);
            var right = new RedisSessionOutbox(other.async(), event -> ack, 2);
            assertTrue(await(left.accepting()));
            assertTrue(await(right.accepting()));
            var first = left.publish(event(1, ONLINE));
            var second = right.publish(event(2, ONLINE));
            boolean firstAccepted = await(first.handle((v, e) -> e == null));
            boolean secondAccepted = await(second.handle((v, e) -> e == null));
            assertNotEquals(firstAccepted, secondAccepted);
            assertEquals(1, redis.zcard(DUE));
            assertFalse(await(right.accepting()));
            await(right.publish(event(3, OFFLINE)));
            assertEquals(2, redis.zcard(DUE));
            ack.complete(null);
            await(left.drain());
            await(right.drain());
            assertEquals(0, redis.dbsize());
        }
    }

    @Test
    void failedRegistrationDoesNotBypassRedis() throws Exception {
        var sent = new CompletableFuture<SessionEvent>();
        var outbox = new RedisSessionOutbox(connection.async(), event -> {
            sent.complete(event);
            return completedFuture(null);
        }, 4);
        redis.set(DUE, "wrong-type");
        assertThrows(ExecutionException.class, () -> await(outbox.accepting()));
        assertThrows(ExecutionException.class, () -> await(outbox.publish(event(1, ONLINE))));
        assertFalse(sent.isDone());
    }

    private static void expireOnlyLease() {
        var ids = redis.zrange(DUE, 0, -1);
        assertEquals(1, ids.size());
        redis.zadd(DUE, 0, ids.getFirst());
    }

    private static SessionEvent event(long id, SessionEventType type) {
        return SessionEvent.newBuilder().setEventId(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(8, id)))
                .setType(type).setScope("test").setEndpointId("sensor").setEpoch(7).build();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionOutboxTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/outbox/RedisSessionOutbox.java`：

```java
package com.aiot.broker.outbox;

import com.aiot.broker.ingress.SessionEventPublisher;
import com.aiot.contract.v1.SessionEvent;
import com.google.protobuf.InvalidProtocolBufferException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.WARNING;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

/** 会话元数据的有界待发区。仅在待发期间按 eventId 去重，消费端仍须幂等。 */
public final class RedisSessionOutbox implements SessionEventPublisher {

    private static final System.Logger LOG = System.getLogger(RedisSessionOutbox.class.getName());
    private static final String PREFIX = "aiot:{session-outbox}:";
    // 同槽；due 的分数是租约到期或重试时刻，created 保留登记时间，供监控最老年龄。
    private static final String[] KEYS = {
            PREFIX + "due", PREFIX + "body", PREFIX + "owner", PREFIX + "failures", PREFIX + "created"
    };
    private static final long LEASE_MS = 30_000;
    private static final String CLOCK = """
            local t = redis.call('TIME')
            local now = t[1] * 1000 + math.floor(t[2] / 1000)
            """;
    private static final String REGISTER = CLOCK + """
            local id, body, owner = ARGV[1], ARGV[2], ARGV[3]
            local previous = redis.call('HGET', KEYS[2], id)
            if previous then
                if previous ~= body then return redis.error_reply('conflicting session eventId') end
                return 0
            end
            if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[4]) then
                return redis.error_reply('session outbox capacity reached')
            end
            redis.call('ZADD', KEYS[1], now + ARGV[5], id)
            redis.call('HSET', KEYS[2], id, body)
            redis.call('HSET', KEYS[3], id, owner)
            redis.call('ZADD', KEYS[5], now, id)
            return 1
            """;
    private static final String CLAIM = CLOCK + """
            local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 64)
            local batch = {}
            for _, id in ipairs(ids) do
                redis.call('ZADD', KEYS[1], now + ARGV[2], id)
                redis.call('HSET', KEYS[3], id, ARGV[1])
                table.insert(batch, id)
                table.insert(batch, redis.call('HGET', KEYS[2], id))
            end
            return batch
            """;
    private static final String SETTLE = CLOCK + """
            local id = ARGV[1]
            if redis.call('HGET', KEYS[3], id) ~= ARGV[2] then return 0 end
            redis.call('HDEL', KEYS[3], id)
            if ARGV[3] == 'ack' then
                redis.call('ZREM', KEYS[1], id)
                redis.call('HDEL', KEYS[2], id)
                redis.call('HDEL', KEYS[4], id)
                redis.call('ZREM', KEYS[5], id)
            else
                local failures = redis.call('HINCRBY', KEYS[4], id, 1)
                local delay = math.min(60000, 1000 * 2 ^ math.min(failures - 1, 6))
                redis.call('ZADD', KEYS[1], now + delay, id)
            end
            return 1
            """;

    private final RedisAsyncCommands<String, String> redis;
    private final SessionEventPublisher target;
    private final int capacity;
    private final Set<CompletableFuture<Void>> pending = new HashSet<>();
    private final Map<String, CompletableFuture<Void>> submissions = new HashMap<>();
    private CompletableFuture<Void> replay = completedFuture(null);

    public RedisSessionOutbox(RedisAsyncCommands<String, String> redis, SessionEventPublisher target, int capacity) {
        if (capacity < 2) throw new IllegalArgumentException("capacity must reserve closing space");
        this.redis = Objects.requireNonNull(redis);
        this.target = Objects.requireNonNull(target);
        this.capacity = capacity;
    }

    /** 接入预检不占位；登记时还会原子复核，至少一半空间留给 OFFLINE。 */
    public CompletionStage<Boolean> accepting() {
        return attempt(() -> redis.zcard(KEYS[0])).thenApply(count -> count < capacity / 2);
    }

    /** 返回值只确认 Redis 登记，不等待目标 ACK。登记即领取首次租约。 */
    @Override
    public synchronized CompletableFuture<Void> publish(SessionEvent event) {
        String id = HexFormat.of().formatHex(event.getEventId().toByteArray());
        String owner = UUID.randomUUID().toString();
        var registered = attempt(() -> {
            if (id.length() != 32) throw new IllegalArgumentException("expected a 16-byte eventId");
            int limit = switch (event.getType()) {
                case ONLINE -> capacity / 2;
                case OFFLINE -> capacity;
                default -> throw new IllegalArgumentException("unknown session event type");
            };
            String body = Base64.getEncoder().encodeToString(event.toByteArray());
            return redis.<Long>eval(REGISTER, ScriptOutputType.INTEGER, KEYS,
                    id, body, owner, Integer.toString(limit), Long.toString(LEASE_MS));
        }).whenComplete((result, error) -> {
            if (error != null) LOG.log(ERROR, "Session registration failed, eventId=" + id, error);
        });

        // 同一终端首发只串行到提交，不等待 ACK。隔离可能阻塞的目标调用，避免占用 Lettuce I/O 线程。
        String endpoint = event.getEndpointId();
        var previous = submissions.getOrDefault(endpoint, completedFuture(null));
        var issued = previous.thenCombineAsync(registered.exceptionally(error -> 0L), (ignored, fresh) ->
                fresh == 1 ? deliver(id, owner, event) : CompletableFuture.<Void>completedFuture(null),
                Thread::startVirtualThread);
        CompletableFuture<Void> submitted = issued.handle((ignored, error) -> null);
        submissions.put(endpoint, submitted);
        var delivery = issued.thenCompose(stage -> stage);
        pending.add(delivery);
        delivery.whenComplete((ignored, error) -> {
            synchronized (this) {
                submissions.remove(endpoint, submitted);
                pending.remove(delivery);
            }
        });
        return registered.thenApply(ignored -> null);
    }

    /** 等待调用前的本机首发和一批到期重放完成；退避中的事件留待后续轮次。 */
    public synchronized CompletionStage<Void> drain() {
        if (replay.isDone()) {
            String owner = UUID.randomUUID().toString();
            replay = attempt(() -> redis.<List<String>>eval(CLAIM, ScriptOutputType.MULTI, KEYS,
                    owner, Long.toString(LEASE_MS))).thenComposeAsync(batch -> replayBatch(owner, batch),
                    Thread::startVirtualThread);
        }
        var work = new ArrayList<>(pending);
        work.add(replay);
        return CompletableFuture.allOf(work.toArray(CompletableFuture[]::new))
                .whenComplete((ignored, error) -> {
                    if (error != null) LOG.log(ERROR, "Session outbox drain failed", error);
                });
    }

    private CompletableFuture<Void> replayBatch(String owner, List<String> batch) {
        var work = new ArrayList<CompletableFuture<Void>>();
        for (int i = 0; i < batch.size(); i += 2) {
            String id = batch.get(i);
            try {
                var event = SessionEvent.parseFrom(Base64.getDecoder().decode(batch.get(i + 1)));
                work.add(deliver(id, owner, event));
            } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
                work.add(settle(id, owner, e));
            }
        }
        return CompletableFuture.allOf(work.toArray(CompletableFuture[]::new));
    }

    private CompletableFuture<Void> deliver(String id, String owner, SessionEvent event) {
        return attempt(() -> target.publish(event)).copy().orTimeout(LEASE_MS, TimeUnit.MILLISECONDS)
                .handle((ignored, error) -> settle(id, owner, error)).thenCompose(stage -> stage);
    }

    private CompletableFuture<Void> settle(String id, String owner, Throwable error) {
        if (error != null) LOG.log(WARNING, "Session retry scheduled, eventId=" + id, error);
        return attempt(() -> redis.<Long>eval(SETTLE, ScriptOutputType.INTEGER, KEYS,
                id, owner, error == null ? "ack" : "retry")).whenComplete((result, failure) -> {
            if (failure != null) LOG.log(ERROR, "Session settlement failed, eventId=" + id, failure);
        }).thenApply(ignored -> null);
    }

    private static <T> CompletableFuture<T> attempt(Supplier<CompletionStage<T>> action) {
        try {
            return action.get().toCompletableFuture();
        } catch (RuntimeException e) {
            return failedFuture(e);
        }
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionOutboxTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 7, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/outbox/RedisSessionOutbox.java \
  aiot-broker/src/test/java/com/aiot/broker/outbox/RedisSessionOutboxTest.java
git diff --cached --check
git commit -m "feat: 上下线事件待发与重放"
```

---

### Task 9: 会话生命周期、抢占和确认

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`
- Create: `aiot-broker/src/main/resources/application.conf`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java`

**Interfaces:**
- Consumes: Task 4 的分类与确认窗口、Task 5 的两个发布接口、Task 6 的目录与节点身份。
- Produces: `SessionContext`、`SessionServices`、`SessionActor`、`SessionSupervisor`，网络层通过出站接口将写操作切回原 Channel。

在会话内串行处理确认，监督者按完整归属处理抢占和迟到退出。不同键哈希碰撞不能造成 Actor 同名。会话测试使用手控回调，真实待发区在 Task 12 装配。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
package com.aiot.broker.session;

import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.ManualIngress;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingSink;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.id.IdGenerator;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class SessionActorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final long EPOCH = 17L;

    private ManualIngress ingress;
    private RecordingEvents events;
    private InMemoryDirectory directory;
    private RecordingSink sink;
    private ActorRef<SessionActor.Command> actor;
    private final SessionContext session = SessionTestKit.context("tbox-01", EPOCH);

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @BeforeEach
    void spawnSession() {
        ingress = new ManualIngress();
        events = new RecordingEvents();
        directory = new InMemoryDirectory();
        sink = new RecordingSink();
        actor = testKit.spawn(SessionActor.create(
            session,
            new SessionServices(ingress, events, directory, SessionTestKit.NODE, 2),
            sink
        ));
    }

    @Test
    void sendsPubacksStrictlyInReceiveOrderOnlyAfterKafkaAck() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 41));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/reply", 1, 7));
        ManualIngress.Pending first = ingress.take();
        ManualIngress.Pending second = ingress.take();

        assertEquals(IngressPriority.TELEMETRY, first.event().priority());
        assertEquals(IngressPriority.CONTROL, second.event().priority());
        assertEquals("prod", first.event().scope());
        assertEquals(EPOCH, first.event().epoch());
        assertEquals(session.connectionId(), first.event().connectionId());
        assertEquals("tbox-m1", first.event().productId());
        assertEquals("tbox-m1-r3", first.event().productRevision());

        // 第二条先被 Kafka 确认，不能跳号回 PUBACK
        second.succeed();
        assertNull(sink.pubAcks.poll(200, TimeUnit.MILLISECONDS));

        first.succeed();
        assertEquals(41, sink.pubAcks.poll(3, TimeUnit.SECONDS));
        assertEquals(7, sink.pubAcks.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void qos0UplinkIsWrittenButNeverAcknowledged() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 0, null));
        ManualIngress.Pending uplink = ingress.take();
        uplink.succeed();

        assertEquals(0, uplink.event().qos());
        assertNull(sink.pubAcks.poll(200, TimeUnit.MILLISECONDS));
    }

    @Test
    void emitsOnlineThenOfflineWithReasonAndUnregistersFromDirectory() throws Exception {
        SessionEvent online = events.take();
        assertEquals(SessionEventType.ONLINE, online.getType());
        assertEquals("tbox-01", online.getEndpointId());
        assertEquals("prod", online.getScope());
        assertEquals(EPOCH, online.getEpoch());
        assertEquals("broker-test", online.getNodeId());
        assertEquals("boot-1", online.getBootId());
        assertEquals("10.0.0.8:50123", online.getRemoteAddress());
        assertEquals(60, online.getKeepAliveSeconds());
        assertEquals(16, online.getEventId().size());

        assertEquals(session.connectionId(), IdGenerator.fromBytes(online.getConnectionId().toByteArray()));
        actor.tell(new SessionActor.DisconnectRequested(session, DisconnectReason.KEEPALIVE_TIMEOUT));

        SessionEvent offline = events.take();
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, offline.getReason());
        assertEquals(EPOCH, offline.getEpoch());
        assertEquals(online.getConnectionId(), offline.getConnectionId());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, sink.closes.poll(3, TimeUnit.SECONDS));
        awaitUnregistered("prod:tbox-01@17");
        assertEquals(session.connectionId(), directory.unregisteredIds.getFirst());
    }

    @Test
    void closesWithPersistFailedAndNeverAcksWhenKafkaWriteFails() throws Exception {
        events.take();
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 41));
        ingress.take().future().completeExceptionally(new IllegalStateException("ISR below min"));

        assertEquals(DisconnectReason.PERSIST_FAILED, sink.closes.poll(3, TimeUnit.SECONDS));
        assertEquals(DisconnectReason.PERSIST_FAILED, events.take().getReason());
        assertTrue(sink.pubAcks.isEmpty());
    }

    @Test
    void dropsQos0UplinkAndKeepsTheConnectionWhenKafkaWriteFails() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 0, null));
        ingress.take().future().completeExceptionally(new IllegalStateException("in-flight budget exhausted"));

        assertNull(sink.closes.poll(200, TimeUnit.MILLISECONDS));

        // 连接仍然可用：随后的 QoS 1 照常确认
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 9));
        ingress.take().succeed();
        assertEquals(9, sink.pubAcks.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void closesWithProtocolErrorWhenInFlightWindowIsExceeded() throws Exception {
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 1));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 2));
        actor.tell(publish("aiot/v1/prod/tbox-01/up/telemetry", 1, 3));

        assertEquals(DisconnectReason.PROTOCOL_ERROR, sink.closes.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void ignoresCommandsCarryingAnotherEpoch() throws Exception {
        for (long epoch : new long[]{EPOCH - 1, EPOCH}) {
            var stale = SessionTestKit.context("tbox-01", epoch);
            actor.tell(publish(stale, "aiot/v1/prod/tbox-01/up/telemetry", 41));
            actor.tell(new SessionActor.DisconnectRequested(stale, DisconnectReason.SUPERSEDED));
        }

        assertNull(ingress.pending.poll(200, TimeUnit.MILLISECONDS));
        assertTrue(sink.closes.isEmpty());
    }

    private void awaitUnregistered(String entry) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!directory.unregistered.contains(entry) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(directory.unregistered.contains(entry), "expected unregister of " + entry);
    }

    @Test
    void expiredInMailboxIsNeverSubmitted() throws Exception {
        actor.tell(new SessionActor.InboundPublish(session, new SessionActor.Delivery(1, 7, System.nanoTime() - 1),
            IngressPriority.CONTROL, "aiot/v1/prod/tbox-01/up/reply", false, Instant.now(), new byte[1]));
        assertEquals(DisconnectReason.PERSIST_FAILED, sink.closes.poll(3, TimeUnit.SECONDS));
        assertTrue(ingress.pending.isEmpty());
        assertTrue(sink.pubAcks.isEmpty());
    }

    private SessionActor.InboundPublish publish(String topic, int qos, Integer packetId) {
        return publish(session, topic, qos == 0 ? null : packetId);
    }

    static SessionActor.InboundPublish publish(SessionContext session, String topic, Integer packetId) {
        var delivery = new SessionActor.Delivery(1, packetId, System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
        return new SessionActor.InboundPublish(session, delivery, new IngressTopicClassifier().classify(topic),
            topic, false, Instant.now(), new byte[]{1, 2});
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
package com.aiot.broker.session;

import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.ManualIngress;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingSink;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionSupervisorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final String TOPIC = "aiot/v1/prod/tbox-01/up/telemetry";

    private ManualIngress ingress;
    private RecordingEvents events;
    private ActorRef<SessionSupervisor.Command> supervisor;

    @AfterAll
    static void tearDown() {
        testKit.shutdownTestKit();
    }

    @BeforeEach
    void spawnSupervisor() {
        ingress = new ManualIngress();
        events = new RecordingEvents();
        supervisor = testKit.spawn(SessionSupervisor.create(
            new SessionServices(ingress, events, new InMemoryDirectory(), SessionTestKit.NODE, 16)
        ));
    }

    @Test
    void sameEpochNewConnectionAlsoSupersedesTheOldOne() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();
        var old = SessionTestKit.context("tbox-01", 2L);
        var current = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(old, older));
        older.actor.get(3, TimeUnit.SECONDS).tell(SessionActorTest.publish(old, TOPIC, 5));
        var late = ingress.take();
        supervisor.tell(new SessionSupervisor.OpenSession(current, newer));
        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        takeEvent(SessionEventType.OFFLINE);
        late.succeed();
        var active = newer.actor.get(3, TimeUnit.SECONDS);
        active.tell(new SessionActor.DisconnectRequested(old, DisconnectReason.CONNECTION_LOST));
        active.tell(SessionActorTest.publish(current, TOPIC, 6));
        ingress.take().succeed();
        assertEquals(6, newer.pubAcks.poll(3, TimeUnit.SECONDS));
        assertTrue(older.pubAcks.isEmpty());
        assertTrue(newer.closes.isEmpty());
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 3L), new RecordingSink()));
        assertEquals(DisconnectReason.SUPERSEDED, newer.closes.poll(3, TimeUnit.SECONDS));
    }

    @Test
    void collidingKeysDoNotCollideInTheActorSystem() throws Exception {
        assertEquals("prod:Aa".hashCode(), "prod:BB".hashCode());
        for (String endpoint : java.util.List.of("Aa", "BB")) {
            supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context(endpoint, 2L), new RecordingSink()));
            assertEquals(endpoint, events.take().getEndpointId());
        }
    }

    @Test
    void newerConnectionOfTheSameEndpointSupersedesTheOlderOne() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 1L), older));
        var current = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(current, newer));

        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        SessionEvent offline = takeEvent(SessionEventType.OFFLINE);
        assertEquals(1L, offline.getEpoch());
        assertEquals(DisconnectReason.SUPERSEDED, offline.getReason());

        // 旧连接残留的上行不再进入会话，新连接的上行正常路由
        var active = newer.actor.get(3, TimeUnit.SECONDS);
        active.tell(SessionActorTest.publish(SessionTestKit.context("tbox-01", 1L), TOPIC, 5));
        active.tell(SessionActorTest.publish(current, TOPIC, 6));
        assertEquals(6, ingress.take().event().packetId());
        assertNull(ingress.pending.poll(200, TimeUnit.MILLISECONDS));
        assertTrue(newer.closes.isEmpty());
    }

    @Test
    void closesConnectionWhoseOpenSessionArrivesAfterANewerEpoch() throws Exception {
        RecordingSink newer = new RecordingSink();
        RecordingSink stale = new RecordingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), newer));
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 1L), stale));

        assertEquals(DisconnectReason.SUPERSEDED, stale.closes.poll(3, TimeUnit.SECONDS));
        assertNull(newer.closes.poll(200, TimeUnit.MILLISECONDS));
    }

    @Test
    void delayedOpenAtSameEpochDoesNotReplaceTheLatestRegistration() throws Exception {
        RecordingSink current = new RecordingSink();
        RecordingSink stale = new RecordingSink();
        var old = SessionTestKit.context("tbox-01", 2L);
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), current));
        supervisor.tell(new SessionSupervisor.OpenSession(old, stale));
        assertEquals(DisconnectReason.SUPERSEDED, stale.closes.poll(3, TimeUnit.SECONDS));
        assertTrue(current.closes.isEmpty());
    }

    private SessionEvent takeEvent(SessionEventType type) throws InterruptedException {
        SessionEvent event = events.take();
        while (event.getType() != type) {
            event = events.take();
        }
        return event;
    }

}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java
package com.aiot.broker.session;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.SessionEventPublisher;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import org.apache.pekko.actor.typed.ActorRef;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;

/** 会话层与接入层测试共用的内存替身。 */
public final class SessionTestKit {

    public static final NodeIdentity NODE = new NodeIdentity("broker-test", "boot-1");
    private static final AtomicLong ORDER = new AtomicLong();

    private SessionTestKit() {}

    public static SessionContext context(String clientId, long epoch) {
        return new SessionContext(new SessionKey("prod", clientId), epoch, UUID.randomUUID(),
            ORDER.incrementAndGet(), "tbox-m1", "tbox-m1-r3", "10.0.0.8:50123", 60);
    }

    /** 上行写入由测试逐条决定成功或失败。 */
    public static final class ManualIngress implements IngressPublisher {
        public final BlockingQueue<Pending> pending = new LinkedBlockingQueue<>();

        public record Pending(RawIngressEvent event, CompletableFuture<PublishReceipt> future) {
            public void succeed() {
                future.complete(new PublishReceipt(event.priority().topicName(), 0, 0L));
            }
        }

        @Override
        public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
            CompletableFuture<PublishReceipt> future = new CompletableFuture<>();
            pending.add(new Pending(event, future));
            return future;
        }

        public Pending take() throws InterruptedException {
            Pending next = pending.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no uplink reached the ingress publisher within 3s");
            }
            return next;
        }
    }

    /** 上行写入立即成功，并记录收到的事件。 */
    public static final class RecordingIngress implements IngressPublisher {
        public final BlockingQueue<RawIngressEvent> events = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<PublishReceipt> publish(RawIngressEvent event) {
            events.add(event);
            return CompletableFuture.completedFuture(new PublishReceipt(event.priority().topicName(), 0, 0L));
        }

        public RawIngressEvent take() throws InterruptedException {
            RawIngressEvent next = events.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no uplink reached the ingress publisher within 3s");
            }
            return next;
        }
    }

    public static final class RecordingEvents implements SessionEventPublisher {
        public final BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<Void> publish(SessionEvent event) {
            events.add(event);
            return CompletableFuture.completedFuture(null);
        }

        public SessionEvent take() throws InterruptedException {
            SessionEvent next = events.poll(3, TimeUnit.SECONDS);
            if (next == null) {
                throw new AssertionError("no session event within 3s");
            }
            return next;
        }
    }

    /** 进程内目录：代次单调递增，记录每次注销；gate 未完成时注册挂起，用来模拟 Redis 往返。 */
    public static final class InMemoryDirectory implements SessionDirectory {
        public final List<String> registered = new CopyOnWriteArrayList<>();
        public final List<String> unregistered = new CopyOnWriteArrayList<>();
        public final List<UUID> registeredIds = new CopyOnWriteArrayList<>();
        public final List<UUID> unregisteredIds = new CopyOnWriteArrayList<>();
        public volatile boolean available = true;
        public volatile CompletableFuture<Void> gate = CompletableFuture.completedFuture(null);
        private final AtomicLong epochs = new AtomicLong(1000L);

        @Override
        public CompletionStage<Registration> register(SessionKey key, UUID connectionId) {
            registeredIds.add(connectionId);
            registered.add(key.canonicalKey());
            if (!available) {
                return CompletableFuture.failedFuture(new IllegalStateException("directory unavailable"));
            }
            return gate.thenApply(open -> new Registration(epochs.incrementAndGet(), "", "", ""));
        }

        @Override
        public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID connectionId) {
            unregisteredIds.add(connectionId);
            unregistered.add(key.canonicalKey() + "@" + epoch);
            return CompletableFuture.completedFuture(true);
        }
    }

    public static final class RecordingSink implements SessionActor.OutboundFrameSink {
        public final BlockingQueue<Integer> pubAcks = new LinkedBlockingQueue<>();
        public final BlockingQueue<DisconnectReason> closes = new LinkedBlockingQueue<>();
        public final CompletableFuture<ActorRef<SessionActor.Command>> actor = new CompletableFuture<>();
        private final AtomicBoolean open = new AtomicBoolean(true);

        @Override
        public void opened(ActorRef<SessionActor.Command> ref) {
            actor.complete(ref);
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public void complete(SessionActor.Delivery delivery, boolean success) {
            if (delivery.packetId() != null && success) pubAcks.add(delivery.packetId());
        }

        @Override
        public void closeConnection(DisconnectReason reason) {
            if (open.getAndSet(false)) closes.add(reason);
        }
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorTest,SessionSupervisorTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java
package com.aiot.broker.session;

import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.PostStop;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * 一条连接对应一个 SessionActor，连接结束即销毁，不保留任何跨连接状态。
 * 启动时写上线事件，停止时写带原因码的下线事件并清除目录归属。
 */
public final class SessionActor extends AbstractBehavior<SessionActor.Command> {

    private static final Logger log = LoggerFactory.getLogger(SessionActor.class);

    public sealed interface Command permits InboundPublish, Persisted, DisconnectRequested {}

    /** 本连接内独立的准入票号；MQTT Packet ID 可重用，不能拿来索引额度。 */
    public record Delivery(long ticket, Integer packetId, long deadlineNanos) {
        public boolean expired() {
            return System.nanoTime() - deadlineNanos >= 0;
        }
    }

    public record InboundPublish(
        SessionContext session,
        Delivery delivery,
        IngressPriority priority,
        String topic,
        boolean dup,
        Instant receivedAt,
        byte[] payload
    ) implements Command {}

    // pipeToSelf 只会投递给原 ActorRef；不能按设备键重新路由 Kafka 回调。
    private record Persisted(long rxSeq, Delivery delivery, boolean success) implements Command {}

    public record DisconnectRequested(SessionContext session, DisconnectReason reason) implements Command {}

    /** 每个实例永久绑定一个 SessionContext 和一个 Channel，closeConnection 必须幂等。 */
    public interface OutboundFrameSink {
        void opened(ActorRef<Command> ref);
        boolean isOpen();
        void complete(Delivery delivery, boolean success);
        void closeConnection(DisconnectReason reason);
    }

    private final SessionContext session;
    private final SessionServices services;
    private final OutboundFrameSink outboundSink;
    private final OrderedAckTracker<Delivery> ackTracker;
    private long qos0Seq = 0L;
    // 未经 DisconnectRequested 就被停止，只可能是 Broker 进程退出
    private DisconnectReason closeReason = DisconnectReason.BROKER_SHUTDOWN;

    public static Behavior<Command> create(SessionContext session, SessionServices services, OutboundFrameSink sink) {
        return Behaviors.setup(ctx -> new SessionActor(ctx, session, services, sink));
    }

    private SessionActor(
        ActorContext<Command> context,
        SessionContext session,
        SessionServices services,
        OutboundFrameSink outboundSink
    ) {
        super(context);
        this.session = session;
        this.services = services;
        this.outboundSink = outboundSink;
        this.ackTracker = new OrderedAckTracker<>(services.maxInFlightPerSession());
        publishSessionEvent(
            baseEvent(SessionEventType.ONLINE)
                .setRemoteAddress(session.remoteAddress())
                .setKeepAliveSeconds(session.keepAliveSeconds())
                .build()
        );
        outboundSink.opened(context.getSelf());
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(InboundPublish.class, this::onInboundPublish)
            .onMessage(Persisted.class, this::onPersisted)
            .onMessage(DisconnectRequested.class, this::onDisconnect)
            .onSignal(PostStop.class, signal -> onPostStop())
            .build();
    }

    private Behavior<Command> onInboundPublish(InboundPublish msg) {
        if (!session.equals(msg.session()) || !outboundSink.isOpen()) {
            return this;
        }
        Delivery delivery = msg.delivery();
        if (delivery.expired()) return closeAndStop(DisconnectReason.PERSIST_FAILED);
        boolean qos1 = delivery.packetId() != null;
        long rxSeq;
        if (qos1) {
            try {
                rxSeq = ackTracker.register(delivery);
            } catch (IllegalStateException windowFull) {
                return closeAndStop(DisconnectReason.PROTOCOL_ERROR);
            }
        } else {
            // QoS 0 没有 PUBACK，用负序号与 QoS 1 的确认序列区分
            rxSeq = --qos0Seq;
        }

        RawIngressEvent event = new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            session.sessionKey().scope(),
            session.endpointId(),
            session.epoch(),
            rxSeq,
            msg.priority(),
            msg.topic(),
            qos1 ? 1 : 0,
            msg.dup(),
            delivery.packetId(),
            msg.receivedAt(),
            msg.payload(),
            session.productId(),
            session.productRevision(),
            session.connectionId(),
            delivery.deadlineNanos()
        );

        try {
            getContext().pipeToSelf(services.ingress().publish(event),
                (receipt, error) -> new Persisted(rxSeq, delivery, error == null && receipt != null));
        } catch (RuntimeException rejected) {
            return onPersisted(new Persisted(rxSeq, delivery, false));
        }
        return this;
    }

    private Behavior<Command> onPersisted(Persisted msg) {
        if (!outboundSink.isOpen()) return this;
        if (msg.delivery().expired()) return closeAndStop(DisconnectReason.PERSIST_FAILED);
        if (msg.rxSeq() <= 0) {
            outboundSink.complete(msg.delivery(), msg.success());
        } else if (!msg.success()) {
            return closeAndStop(DisconnectReason.PERSIST_FAILED);
        } else {
            for (Delivery ready : ackTracker.markPersisted(msg.rxSeq())) {
                if (ready.expired()) return closeAndStop(DisconnectReason.PERSIST_FAILED);
                outboundSink.complete(ready, true);
            }
        }
        return this;
    }

    private Behavior<Command> onDisconnect(DisconnectRequested msg) {
        if (!session.equals(msg.session())) {
            return this;
        }
        return closeAndStop(msg.reason());
    }

    private Behavior<Command> closeAndStop(DisconnectReason reason) {
        closeReason = reason;
        return Behaviors.stopped();
    }

    private Behavior<Command> onPostStop() {
        outboundSink.closeConnection(closeReason);
        publishSessionEvent(baseEvent(SessionEventType.OFFLINE).setReason(closeReason).build());
        services.unregister(session);
        return this;
    }

    private SessionEvent.Builder baseEvent(SessionEventType type) {
        return SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(type)
            .setScope(session.sessionKey().scope())
            .setEndpointId(session.endpointId())
            .setEpoch(session.epoch())
            .setConnectionId(ByteString.copyFrom(IdGenerator.toBytes(session.connectionId())))
            .setNodeId(services.node().nodeId())
            .setBootId(services.node().bootId())
            .setOccurredAtMs(System.currentTimeMillis());
    }

    private void publishSessionEvent(SessionEvent event) {
        try {
            services.events().publish(event).whenComplete((ok, err) -> {
                if (err != null) log.error("Session event enqueue failed: {}", event.getType(), err);
            });
        } catch (RuntimeException rejected) {
            log.error("Session event enqueue rejected: {}", event.getType(), rejected);
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;
import java.util.UUID;

/** 一条已通过鉴权并取得连接代次的连接。身份字段全部来自 JWT，不来自载荷。 */
public record SessionContext(
    SessionKey sessionKey,
    long epoch,
    UUID connectionId,
    long registrationOrder,
    String productId,
    String productRevision,
    String remoteAddress,
    int keepAliveSeconds
) {
    public String endpointId() {
        return sessionKey.clientId();
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java
package com.aiot.broker.session;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.SessionEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public record SessionServices(
    IngressPublisher ingress,
    SessionEventPublisher events,
    SessionDirectory directory,
    NodeIdentity node,
    int maxInFlightPerSession
) {
    private static final Logger log = LoggerFactory.getLogger(SessionServices.class);

    void unregister(SessionContext session) {
        try {
            directory.unregister(session.sessionKey(), session.epoch(), session.connectionId())
                .whenComplete((removed, error) -> {
                    if (error != null) log.warn("Directory unregister failed: {}", session.connectionId(), error);
                });
        } catch (RuntimeException error) {
            log.warn("Directory unregister rejected: {}", session.connectionId(), error);
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DisconnectReason;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;

import java.util.HashMap;
import java.util.Map;

/** 仅负责生命周期。PUBLISH 由连接直接投递给自己的匿名子 Actor。 */
public final class SessionSupervisor extends AbstractBehavior<SessionSupervisor.Command> {

    public sealed interface Command permits OpenSession, SessionStopped {}

    public record OpenSession(SessionContext session, SessionActor.OutboundFrameSink sink) implements Command {}

    private record SessionStopped(SessionKey key, ActorRef<SessionActor.Command> ref) implements Command {}

    private record ActiveSession(SessionContext session, ActorRef<SessionActor.Command> ref,
                                 SessionActor.OutboundFrameSink sink) {}

    private final SessionServices services;
    private final Map<SessionKey, ActiveSession> sessions = new HashMap<>();

    public static Behavior<Command> create(SessionServices services) {
        return Behaviors.setup(ctx -> new SessionSupervisor(ctx, services));
    }

    private SessionSupervisor(ActorContext<Command> context, SessionServices services) {
        super(context);
        this.services = services;
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(OpenSession.class, this::onOpenSession)
            .onMessage(SessionStopped.class, this::onSessionStopped)
            .build();
    }

    private Behavior<Command> onOpenSession(OpenSession msg) {
        SessionContext session = msg.session();
        SessionKey key = session.sessionKey();
        ActiveSession existing = sessions.get(key);
        if (existing != null) {
            SessionContext current = existing.session();
            // 目录可能重复给出相同 epoch。以发起注册时的本地序号破平局，不按回调到达顺序。
            if (session.epoch() < current.epoch()
                || (session.epoch() == current.epoch() && session.registrationOrder() <= current.registrationOrder())) {
                msg.sink().closeConnection(DisconnectReason.SUPERSEDED);
                if (!session.connectionId().equals(current.connectionId())) {
                    services.unregister(session);
                }
                return this;
            }
            existing.ref().tell(new SessionActor.DisconnectRequested(current, DisconnectReason.SUPERSEDED));
            existing.sink().closeConnection(DisconnectReason.SUPERSEDED);
        }
        ActorRef<SessionActor.Command> ref = getContext().spawnAnonymous(
            SessionActor.create(session, services, msg.sink())
        );
        getContext().watchWith(ref, new SessionStopped(key, ref));
        sessions.put(key, new ActiveSession(session, ref, msg.sink()));
        return this;
    }

    private Behavior<Command> onSessionStopped(SessionStopped msg) {
        ActiveSession active = sessions.get(msg.key());
        if (active != null && active.ref().equals(msg.ref())) {
            sessions.remove(msg.key());
        }
        return this;
    }
}
```

创建 `aiot-broker/src/main/resources/application.conf`：

```hocon
# aiot-broker/src/main/resources/application.conf
pekko {
  loglevel = "INFO"
  # 会话事件必须在 Actor 停止时写出，交给 BrokerRuntime 按顺序停机，不让 JVM 钩子抢先终止 ActorSystem
  coordinated-shutdown.run-by-jvm-shutdown-hook = off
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

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorTest,SessionSupervisorTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 13, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java \
  aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java \
  aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java \
  aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java \
  aiot-broker/src/main/resources/application.conf \
  aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java \
  aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java \
  aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java
git diff --cached --check
git commit -m "feat: 会话生命周期、抢占和确认"
```

---

### Task 10: Topic 授权与 MQTT 校时

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java`

**Interfaces:**
- Consumes: Task 3 的设备声明及 Netty MQTT。
- Produces: `TopicAcl.canPublish(String)`、`canSubscribe(String)`、`MqttTimeSyncHandler.replyFastPath(ChannelHandlerContext, String, ByteBuf)`。

只接受本身份下的 Topic 空间。校时请求和响应固定为 8、24 字节，QoS 0 旁路业务解码与 Kafka。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java
package com.aiot.broker.transport;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttTimeSyncHandlerTest {

    private static final String REQUEST_TOPIC = "aiot/v1/prod/tbox-017/up/time";

    @Test
    void recognisesOnlyTheTimeTopic() {
        assertTrue(MqttTimeSyncHandler.isTimeSyncTopic(REQUEST_TOPIC));
        assertFalse(MqttTimeSyncHandler.isTimeSyncTopic("aiot/v1/prod/tbox-017/up/telemetry"));
        assertFalse(MqttTimeSyncHandler.isTimeSyncTopic(null));
    }

    @Test
    void repliesOnTheDownTopicEchoingT1AndAddingTwoServerTimestamps() {
        EmbeddedChannel channel = channel();
        long before = System.currentTimeMillis();

        channel.writeInbound(Unpooled.buffer(8).writeLong(1_700_000_000_123L));

        MqttPublishMessage reply = channel.readOutbound();
        try {
            assertEquals("aiot/v1/prod/tbox-017/down/time", reply.variableHeader().topicName());
            assertEquals(MqttQoS.AT_MOST_ONCE, reply.fixedHeader().qosLevel());
            ByteBuf payload = reply.payload();
            assertEquals(24, payload.readableBytes());
            assertEquals(1_700_000_000_123L, payload.readLong());
            long t2 = payload.readLong();
            long t3 = payload.readLong();
            assertTrue(t2 >= before && t3 >= t2);
        } finally {
            reply.release();
        }
        assertFalse(channel.finish());
    }

    @Test
    void staysSilentWhenTheRequestCarriesNoTimestamp() {
        EmbeddedChannel channel = channel();

        channel.writeInbound(Unpooled.buffer(4).writeInt(7));

        assertNull(channel.readOutbound());
        assertFalse(channel.finish());
    }

    private static EmbeddedChannel channel() {
        return new EmbeddedChannel(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                ByteBuf payload = (ByteBuf) msg;
                try {
                    MqttTimeSyncHandler.replyFastPath(ctx, REQUEST_TOPIC, payload);
                } finally {
                    payload.release();
                }
            }
        });
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java
package com.aiot.broker.transport;

import com.aiot.common.auth.DeviceClaims;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicAclTest {

    private final TopicAcl acl = new TopicAcl(
        new DeviceClaims("tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", Instant.MAX)
    );

    @Test
    void allowsPublishOnlyUnderOwnUpNamespace() {
        assertTrue(acl.canPublish("aiot/v1/prod/tbox-017/up/telemetry"));
        assertTrue(acl.canPublish("aiot/v1/prod/tbox-017/up/reply/readFirmwareVersion"));

        assertFalse(acl.canPublish("aiot/v1/prod/tbox-018/up/telemetry"), "another endpoint");
        assertFalse(acl.canPublish("aiot/v1/test/tbox-017/up/telemetry"), "another scope");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-0170/up/telemetry"), "prefix of a longer endpoint id");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/down/reply"), "downlink namespace");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/up/"), "empty type");
        assertFalse(acl.canPublish("aiot/v1/prod/tbox-017/up/+"), "wildcards are not valid in a topic name");
        assertFalse(acl.canPublish(null));
    }

    @Test
    void allowsSubscribeOnlyToFiltersConfinedToOwnDownNamespace() {
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/#"));
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/+/req"));
        assertTrue(acl.canSubscribe("aiot/v1/prod/tbox-017/down/time"));

        assertFalse(acl.canSubscribe("#"));
        assertFalse(acl.canSubscribe("aiot/v1/prod/+/down/#"), "wildcard in place of the endpoint id");
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-017/#"), "would also match the up namespace");
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-018/down/#"));
        assertFalse(acl.canSubscribe("aiot/v1/prod/tbox-017/up/#"));
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='MqttTimeSyncHandlerTest,TopicAclTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java`：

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

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java
package com.aiot.broker.transport;

import com.aiot.common.auth.DeviceClaims;

/**
 * 终端只能在自己的命名空间内发布和订阅：上行 aiot/v1/{scope}/{endpointId}/up/...，
 * 下行 aiot/v1/{scope}/{endpointId}/down/...。scope 与 endpointId 取自 JWT。
 * 前缀本身不含通配符，因此前缀之后无论出现什么通配符，匹配空间都落在本终端之内。
 */
public final class TopicAcl {

    private final String upPrefix;
    private final String downPrefix;

    public TopicAcl(DeviceClaims claims) {
        String root = "aiot/v1/" + claims.scope() + "/" + claims.endpointId();
        this.upPrefix = root + "/up/";
        this.downPrefix = root + "/down/";
    }

    public boolean canPublish(String topic) {
        return topic != null
            && topic.length() > upPrefix.length()
            && topic.startsWith(upPrefix)
            && topic.indexOf('#') < 0
            && topic.indexOf('+') < 0;
    }

    public boolean canSubscribe(String topicFilter) {
        return topicFilter != null
            && topicFilter.length() > downPrefix.length()
            && topicFilter.startsWith(downPrefix);
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='MqttTimeSyncHandlerTest,TopicAclTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java
git diff --cached --check
git commit -m "feat: Topic 授权与 MQTT 校时"
```

---

### Task 11: Netty 接入、复制前准入与背压

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/ConnectionFlowTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/IngressBudgetTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java`

**Interfaces:**
- Consumes: Task 3 的验签器、Task 6～9 的目录、名单、待发区准入与会话，Task 10 的授权和校时。
- Produces: `BrokerNettyConfig.defaults(String, int)`、`ConnectionServices`、`MqttConnectionHandler`、`MqttBrokerServer.start()` / `stopAccepting()` / `close()`。

先核对受控 MQTT 子集和身份，再登记归属。预读报文、载荷复制、邮箱、Kafka 回调和断连必须有明确的所有权及容量释放路径。测试夹具不使用真实设备。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/ConnectionFlowTest.java`：

```java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.aiot.common.model.IngressPriority.HISTORY;
import static io.netty.handler.codec.mqtt.MqttQoS.*;
import static org.junit.jupiter.api.Assertions.*;

/** 在真实编解码器之外精确控制同一批次解帧、可写状态、时间和回调顺序。 */
class ConnectionFlowTest {
    private static final ActorTestKit KIT = ActorTestKit.create();
    private static final String TOPIC = "aiot/v1/prod/box/up/history";
    private final TestProbe<SessionSupervisor.Command> supervisor = KIT.createTestProbe();
    private final TestProbe<SessionActor.Command> actor = KIT.createTestProbe();
    private final InMemoryDirectory directory = new InMemoryDirectory();
    private final IngressBudget.Limits limits = new IngressBudget.Limits(1, 128, 2, 256);
    private final IngressBudget budget = new IngressBudget(3, Duration.ofSeconds(2), limits, limits, limits);
    private final EmbeddedChannel channel = new EmbeddedChannel();
    private SessionActor.OutboundFrameSink sink;
    private String token;

    @BeforeEach
    void setUp() throws Exception {
        var generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        var pair = generator.generateKeyPair();
        var verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("key", (ECPublicKey) pair.getPublic()));
        token = new DeviceJwtIssuer("key", (ECPrivateKey) pair.getPrivate()).issue(
            new DeviceClaims("box", "prod", "p", "v", 1, "jti", Instant.now().plusSeconds(120)));
        var services = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
            (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(),
            () -> CompletableFuture.completedFuture(true), budget);
        channel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
        channel.pipeline().addLast(new MqttConnectionHandler(services));
    }

    @AfterEach
    void finish() { channel.finishAndReleaseAll(); }

    @AfterAll
    static void shutdown() { KIT.shutdownTestKit(); }

    private void connect() {
        channel.writeInbound(MqttTestClient.connect("box", token, 60));
        channel.runPendingTasks();
        sink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
        sink.opened(actor.ref());
        channel.runPendingTasks();
        assertInstanceOf(MqttConnAckMessage.class, channel.readOutbound());
    }

    private SessionActor.Delivery send() {
        var frame = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 7, new byte[12]);
        channel.writeInbound(frame);
        assertEquals(0, frame.refCnt());
        return actor.expectMessageClass(SessionActor.InboundPublish.class).delivery();
    }

    @Test
    void stopsReadingDropsAlreadyDecodedQosZeroAndResumesAfterAck() {
        connect();
        var delivery = send();
        assertFalse(channel.config().isAutoRead());
        channel.writeInbound(MqttTestClient.publish(TOPIC, AT_MOST_ONCE, 0, new byte[1]));
        assertEquals(1, budget.droppedQos0());
        actor.expectNoMessage(Duration.ofMillis(20));
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertEquals(7, ((MqttPubAckMessage) channel.readOutbound()).variableHeader().messageId());
        assertTrue(channel.config().isAutoRead());
        assertEquals(0, budget.inFlightBytes(HISTORY));
    }

    @Test
    void alreadyDecodedQosOneCannotQueueBehindSaturation() {
        connect();
        var delivery = send();
        channel.writeInbound(MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 8, new byte[1]));
        assertClosedWithoutAck(delivery);
    }

    @Test
    void timeoutReclaimsPermitEvenIfPublisherNeverResponds() {
        connect();
        var delivery = send();
        channel.advanceTimeBy(3, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertClosedWithoutAck(delivery);
    }

    @Test
    void unwritableAtAckCannotBuildAnOutboundQueue() {
        connect();
        var delivery = send();
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, false);
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertClosedWithoutAck(delivery);
    }

    @Test
    void channelCloseReclaimsQuotaBeforeLateSuccess() {
        connect();
        var delivery = send();
        channel.close();
        assertClosedWithoutAck(delivery);
    }

    private void assertClosedWithoutAck(SessionActor.Delivery delivery) {
        assertFalse(channel.isActive());
        assertEquals(0, budget.inFlight(HISTORY));
        assertEquals(0, budget.inFlightBytes(HISTORY));
        sink.complete(delivery, true);
        channel.runPendingTasks();
        assertNull(channel.readOutbound());
        assertEquals(0, budget.inFlight(HISTORY));
    }

    @Test
    void rejectsExcessPipelinedBytesAndCompensatesLateRegistration() {
        directory.gate = new CompletableFuture<>();
        channel.writeInbound(MqttTestClient.connect("box", token, 60));
        channel.runPendingTasks();
        var first = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 1, new byte[96 * 1024]);
        var second = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 2, new byte[96 * 1024]);
        var third = MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 3, new byte[96 * 1024]);
        channel.writeInbound(first, second, third);
        assertFalse(channel.isActive());
        assertEquals(0, first.refCnt() + second.refCnt() + third.refCnt());
        directory.gate.complete(null);
        channel.runPendingTasks();
        assertEquals(1, directory.registeredIds.size());
        assertEquals(directory.registeredIds, directory.unregisteredIds);
        supervisor.expectNoMessage(Duration.ofMillis(20));
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/IngressBudgetTest.java`：

```java
package com.aiot.broker.transport;

import java.time.Duration;
import org.junit.jupiter.api.Test;

import static com.aiot.common.model.IngressPriority.*;
import static org.junit.jupiter.api.Assertions.*;

class IngressBudgetTest {
    private final IngressBudget budget = new IngressBudget(6, Duration.ofSeconds(1),
        new IngressBudget.Limits(2, 80, 3, 100),
        new IngressBudget.Limits(2, 80, 3, 100),
        new IngressBudget.Limits(2, 80, 3, 100));

    @Test
    void nodeAndConnectionCountsAreIndependentAndCloseIsIdempotent() {
        var first = budget.window();
        var second = budget.window();
        var one = first.tryAcquire(HISTORY, 1);
        assertNotNull(first.tryAcquire(HISTORY, 1));
        assertNull(first.tryAcquire(HISTORY, 1));
        assertNotNull(second.tryAcquire(HISTORY, 1));
        assertNull(second.tryAcquire(HISTORY, 1));
        assertNotNull(first.tryAcquire(CONTROL, 1));
        assertNotNull(second.tryAcquire(TELEMETRY, 1));
        one.close();
        one.close();
        assertNotNull(second.tryAcquire(HISTORY, 1));
        assertNull(first.tryAcquire(HISTORY, 1));
    }

    @Test
    void failedByteReservationDoesNotConsumeASlotOrBorrowControlCapacity() {
        var first = budget.window();
        var second = budget.window();
        var full = first.tryAcquire(HISTORY, 80);
        assertNull(first.tryAcquire(HISTORY, 1));
        assertNull(second.tryAcquire(HISTORY, 21));
        assertNotNull(second.tryAcquire(HISTORY, 20));
        assertNotNull(first.tryAcquire(CONTROL, 80));
        full.close();
        assertNotNull(second.tryAcquire(HISTORY, 60));
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.session.SessionServices;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.session.SessionTestKit;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingIngress;
import com.aiot.broker.transport.MqttTestClient.ReceivedPublish;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.X509Bundle;
import org.apache.pekko.actor.typed.ActorSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MqttBrokerTest {

    private static final String TELEMETRY_TOPIC = "aiot/v1/prod/tbox-017/up/telemetry";

    private final RecordingIngress ingress = new RecordingIngress();
    private final RecordingEvents events = new RecordingEvents();
    private final InMemoryDirectory directory = new InMemoryDirectory();
    private final Set<String> revokedEndpoints = ConcurrentHashMap.newKeySet();
    private CompletableFuture<Boolean> accepting = CompletableFuture.completedFuture(true);

    private DeviceJwtIssuer issuer;
    private ActorSystem<SessionSupervisor.Command> system;
    private ConnectionServices services;
    private MqttBrokerServer server;
    private int port;

    @BeforeEach
    void startBroker() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = generator.generateKeyPair();
        issuer = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate());
        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        verifier.replaceKeys(Map.of("k1", (ECPublicKey) keyPair.getPublic()));

        system = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(ingress, events, directory, SessionTestKit.NODE, 16)),
            "mqtt-broker-test"
        );
        services = new ConnectionServices(
            BrokerNettyConfig.defaults("127.0.0.1", 0),
            verifier,
            (endpointId, jti) -> revokedEndpoints.contains(endpointId),
            directory,
            system,
            Clock.systemUTC(),
            () -> accepting,
            IngressBudget.defaults(16)
        );
        server = new MqttBrokerServer(services, null);
        port = server.start();
    }

    @AfterEach
    void stopBroker() {
        server.close();
        system.terminate();
    }

    @Test
    void acceptsValidJwtAndAcknowledgesQos1UplinkAfterItIsPersisted() throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect("tbox-017", token("tbox-017"), 60));
            MqttConnAckMessage connAck = client.expect(MqttConnAckMessage.class);
            assertEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED, connAck.variableHeader().connectReturnCode());
            assertFalse(connAck.variableHeader().isSessionPresent());

            byte[] frame = {0x23, 0x23, 0x01, 0x7F};
            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-017/up/reply", MqttQoS.AT_LEAST_ONCE, 41, frame));
            assertEquals(41, client.expect(MqttPubAckMessage.class).variableHeader().messageId());

            RawIngressEvent uplink = ingress.take();
            assertEquals(IngressPriority.CONTROL, uplink.priority());
            assertEquals("prod", uplink.scope());
            assertEquals("prod:tbox-017", uplink.partitionKey());
            assertEquals("tbox-017", uplink.endpointId());
            assertEquals(1001L, uplink.epoch());
            assertEquals("tbox-m1", uplink.productId());
            assertEquals("tbox-m1-r3", uplink.productRevision());
            assertEquals(directory.registeredIds.getFirst(), uplink.connectionId());
            assertTrue(uplink.deadlineNanos() - System.nanoTime() > 0);
            assertArrayEquals(frame, uplink.payload());

            SessionEvent online = events.take();
            assertEquals(SessionEventType.ONLINE, online.getType());
            assertEquals(uplink.connectionId(), IdGenerator.fromBytes(online.getConnectionId().toByteArray()));
            assertEquals(1001L, online.getEpoch());
            assertEquals(60, online.getKeepAliveSeconds());
            assertTrue(online.getRemoteAddress().startsWith("127.0.0.1:"));
        }
    }

    @Test
    void refusesPersistentSessionsAndWillsBeforeRegistration() throws Exception {
        for (boolean will : List.of(false, true)) {
            try (MqttTestClient client = new MqttTestClient(port)) {
                var connect = MqttMessageBuilders.connect().protocolVersion(MqttVersion.MQTT_3_1_1)
                    .clientId("tbox-017").keepAlive(60).username("tbox-017").password(token("tbox-017"))
                    .cleanSession(will);
                if (will) connect.willFlag(true).willTopic(TELEMETRY_TOPIC).willMessage("lost");
                client.send(connect.build());
                assertNotEquals(MqttConnectReturnCode.CONNECTION_ACCEPTED,
                    client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode());
                assertTrue(client.awaitClosedByServer());
            }
        }
        assertTrue(directory.registered.isEmpty());
    }

    @Test
    void retainedMessagesAreProtocolErrorsEvenForTimeSync() throws Exception {
        for (String topic : List.of(TELEMETRY_TOPIC, "aiot/v1/prod/tbox-017/up/time")) {
            try (MqttTestClient client = connected("tbox-017")) {
                client.send(MqttMessageBuilders.publish().topicName(topic).qos(MqttQoS.AT_MOST_ONCE)
                    .retained(true).payload(Unpooled.wrappedBuffer(new byte[8])).build());
                assertTrue(client.awaitClosedByServer());
                assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
                assertNull(client.poll(10));
            }
        }
        assertTrue(ingress.events.isEmpty());
    }

    @Test
    void rejectsConnectWithoutUsableJwt() throws Exception {
        String expired = issuer.issue(claims("tbox-017", Instant.now().minusSeconds(1)));

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", null, 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", "garbage", 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, connectReturnCode("tbox-017", expired, 60));
        assertTrue(events.events.isEmpty(), "rejected connects must not produce session events");
    }

    @Test
    void rejectsRevokedEndpointAndClientIdThatDiffersFromJwtSubject() throws Exception {
        revokedEndpoints.add("tbox-revoked");

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED, connectReturnCode("tbox-revoked", token("tbox-revoked"), 60));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED, connectReturnCode("tbox-018", token("tbox-017"), 60));
    }

    @Test
    void rejectsKeepAliveOutsideConfiguredBoundsAndUnsupportedProtocolVersion() throws Exception {
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, connectReturnCode("tbox-017", token("tbox-017"), 5));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED, connectReturnCode("tbox-017", token("tbox-017"), 3600));

        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect(MqttVersion.MQTT_5, "tbox-017", token("tbox-017"), 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertTrue(client.awaitClosedByServer());
        }
    }

    @Test
    void checksOutboxBeforeTouchingDirectoryEvenOnFailure() throws Exception {
        accepting = CompletableFuture.completedFuture(false);
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE,
            connectReturnCode("tbox-017", token("tbox-017"), 60));
        accepting = CompletableFuture.failedFuture(new IllegalStateException("outbox unavailable"));
        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE,
            connectReturnCode("tbox-017", token("tbox-017"), 60));
        assertTrue(directory.registered.isEmpty());
    }

    @Test
    void refusesNewConnectionsWhileSessionDirectoryIsUnavailable() throws Exception {
        directory.available = false;

        assertEquals(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE, connectReturnCode("tbox-017", token("tbox-017"), 60));
    }

    @Test
    void processesPacketsPipelinedBehindConnectOnceTheDirectoryAnswers() throws Exception {
        directory.gate = new CompletableFuture<>();
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(
                MqttTestClient.connect("tbox-017", token("tbox-017"), 60),
                MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 9, new byte[]{1})
            );
            assertNull(client.poll(300), "nothing may be answered before the directory registration completes");

            directory.gate.complete(null);

            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertEquals(9, client.expect(MqttPubAckMessage.class).variableHeader().messageId());
        }
    }

    @Test
    void disconnectsEndpointPublishingOutsideItsOwnNamespace() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-018/up/telemetry", MqttQoS.AT_LEAST_ONCE, 1, new byte[]{1}));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.NOT_AUTHORIZED, takeOffline().getReason());
            assertTrue(ingress.events.isEmpty());
        }
    }

    @Test
    void disconnectsOnQos2Publish() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.EXACTLY_ONCE, 1, new byte[]{1}));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
        }
    }

    @Test
    void disconnectsOnFrameLargerThanTheConfiguredLimit() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            byte[] oversized = new byte[services.config().maxMqttFrameBytes() + 1];
            client.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 1, oversized));

            assertTrue(client.awaitClosedByServer());
            assertEquals(DisconnectReason.PROTOCOL_ERROR, takeOffline().getReason());
            assertTrue(ingress.events.isEmpty());
        }
    }

    @Test
    void ignoresSecondConnectPipelinedBehindARejectedOne() throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(
                MqttTestClient.connect("tbox-017", "garbage", 60),
                MqttTestClient.connect("tbox-017", token("tbox-017"), 60)
            );

            assertEquals(
                MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertTrue(client.awaitClosedByServer());
            assertNull(client.poll(200));
            assertTrue(directory.registered.isEmpty());
            assertTrue(events.events.isEmpty());
        }
    }

    @Test
    void grantsSubscriptionsOnlyInsideOwnDownNamespaceAndAnswersUnsubscribeAndPing() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(MqttMessageBuilders.subscribe()
                .messageId(3)
                .addSubscription(MqttQoS.AT_LEAST_ONCE, "aiot/v1/prod/tbox-017/down/#")
                .addSubscription(MqttQoS.EXACTLY_ONCE, "aiot/v1/prod/tbox-017/down/reply")
                .addSubscription(MqttQoS.AT_MOST_ONCE, "aiot/v1/prod/tbox-017/down/time")
                .addSubscription(MqttQoS.AT_LEAST_ONCE, "aiot/v1/prod/+/down/#")
                .build());
            MqttSubAckMessage subAck = client.expect(MqttSubAckMessage.class);
            assertEquals(3, subAck.variableHeader().messageId());
            assertEquals(List.of(1, 1, 0, 0x80), subAck.payload().grantedQoSLevels());

            client.send(MqttMessageBuilders.unsubscribe().messageId(4).addTopicFilter("aiot/v1/prod/tbox-017/down/#").build());
            assertEquals(4, client.expect(MqttUnsubAckMessage.class).variableHeader().messageId());

            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false, MqttQoS.AT_MOST_ONCE, false, 0)));
            assertEquals(MqttMessageType.PINGRESP, client.expect(MqttMessage.class).fixedHeader().messageType());
        }
    }

    @Test
    void answersQos0TimeSyncLocallyWithoutWritingToKafka() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            long t1 = System.currentTimeMillis();
            client.send(MqttTestClient.publish(
                "aiot/v1/prod/tbox-017/up/time", MqttQoS.AT_MOST_ONCE, 0, ByteBuffer.allocate(8).putLong(t1).array()
            ));

            ReceivedPublish reply = client.expect(ReceivedPublish.class);
            assertEquals("aiot/v1/prod/tbox-017/down/time", reply.topic());
            ByteBuffer timestamps = ByteBuffer.wrap(reply.payload());
            assertEquals(24, timestamps.remaining());
            assertEquals(t1, timestamps.getLong());
            long t2 = timestamps.getLong();
            long t3 = timestamps.getLong();
            assertTrue(t2 >= t1 && t3 >= t2);
            assertTrue(ingress.events.isEmpty(), "time sync must bypass Kafka");
        }
    }

    @Test
    void reportsNormalDisconnectAndClearsDirectoryEntry() throws Exception {
        try (MqttTestClient client = connected("tbox-017")) {
            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0)));

            assertTrue(client.awaitClosedByServer());
            SessionEvent offline = takeOffline();
            assertEquals(DisconnectReason.NORMAL_DISCONNECT, offline.getReason());
            assertEquals(1001L, offline.getEpoch());
            awaitUnregistered("prod:tbox-017@1001");
        }
    }

    @Test
    void reportsConnectionLostWhenThePeerDropsWithoutDisconnect() throws Exception {
        MqttTestClient client = connected("tbox-017");
        client.close();

        assertEquals(DisconnectReason.CONNECTION_LOST, takeOffline().getReason());
    }

    @Test
    void secondConnectionOfTheSameEndpointClosesTheFirst() throws Exception {
        try (MqttTestClient first = connected("tbox-017"); MqttTestClient second = connected("tbox-017")) {
            assertTrue(first.awaitClosedByServer());
            SessionEvent offline = takeOffline();
            assertEquals(DisconnectReason.SUPERSEDED, offline.getReason());
            assertEquals(1001L, offline.getEpoch());

            second.send(MqttTestClient.publish(TELEMETRY_TOPIC, MqttQoS.AT_LEAST_ONCE, 5, new byte[]{1}));
            assertEquals(5, second.expect(MqttPubAckMessage.class).variableHeader().messageId());
            assertEquals(1002L, ingress.take().epoch());
        }
    }

    @Test
    void formatsRemoteAddressWithBracketsAroundIpv6() throws Exception {
        assertEquals(
            "10.0.0.8:50123",
            MqttConnectionHandler.formatRemoteAddress(new InetSocketAddress(InetAddress.getByName("10.0.0.8"), 50123))
        );
        assertEquals(
            "[2001:db8:0:0:0:0:0:17]:50123",
            MqttConnectionHandler.formatRemoteAddress(new InetSocketAddress(InetAddress.getByName("2001:db8::17"), 50123))
        );
    }

    @Test
    void servesMqttOverTls() throws Exception {
        X509Bundle ca = new CertificateBuilder().subject("CN=aiot-test-ca").setIsCertificateAuthority(true).buildSelfSigned();
        X509Bundle leaf = new CertificateBuilder().subject("CN=localhost").addSanIpAddress("127.0.0.1").buildIssuedBy(ca);
        SslContext serverTls = SslContextBuilder.forServer(leaf.toKeyManagerFactory()).build();
        SslContext clientTls = SslContextBuilder.forClient().trustManager(ca.toTrustManagerFactory()).build();

        try (MqttBrokerServer tlsServer = new MqttBrokerServer(services, serverTls)) {
            int tlsPort = tlsServer.start();
            try (MqttTestClient client = new MqttTestClient(tlsPort, clientTls)) {
                client.send(MqttTestClient.connect("tbox-017", token("tbox-017"), 60));
                assertEquals(
                    MqttConnectReturnCode.CONNECTION_ACCEPTED,
                    client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
                );
            }
        }
    }

    private MqttTestClient connected(String clientId) throws Exception {
        MqttTestClient client = new MqttTestClient(port);
        client.send(MqttTestClient.connect(clientId, token(clientId), 60));
        assertEquals(
            MqttConnectReturnCode.CONNECTION_ACCEPTED,
            client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
        );
        return client;
    }

    private MqttConnectReturnCode connectReturnCode(String clientId, String jwt, int keepAlive) throws Exception {
        try (MqttTestClient client = new MqttTestClient(port)) {
            client.send(MqttTestClient.connect(clientId, jwt, keepAlive));
            MqttConnectReturnCode code = client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode();
            assertTrue(client.awaitClosedByServer(), "a refused connection must be closed by the broker");
            return code;
        }
    }

    private SessionEvent takeOffline() throws InterruptedException {
        SessionEvent event = events.take();
        while (event.getType() != SessionEventType.OFFLINE) {
            event = events.take();
        }
        return event;
    }

    private void awaitUnregistered(String entry) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!directory.unregistered.contains(entry) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(directory.unregistered.contains(entry), "expected unregister of " + entry);
    }

    private String token(String endpointId) {
        return issuer.issue(claims(endpointId, Instant.now().plusSeconds(3600)));
    }

    private static DeviceClaims claims(String endpointId, Instant expiresAt) {
        return new DeviceClaims(endpointId, "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-" + endpointId, expiresAt);
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java
package com.aiot.broker.transport;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.ssl.SslContext;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** 测试用的最小 MQTT 客户端：直接收发 Netty 的 MQTT 报文对象，不做任何自动应答。 */
public final class MqttTestClient implements AutoCloseable {

    /** 收到的 PUBLISH 在 EventLoop 内复制成字节数组，避免把池化 ByteBuf 带出线程。 */
    public record ReceivedPublish(String topic, byte[] payload) {}

    private final MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    private final BlockingQueue<Object> received = new LinkedBlockingQueue<>();
    private final Channel channel;

    public MqttTestClient(int port) throws InterruptedException {
        this(port, null);
    }

    public MqttTestClient(int port, SslContext sslContext) throws InterruptedException {
        this.channel = new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    if (sslContext != null) {
                        ch.pipeline().addLast(sslContext.newHandler(ch.alloc(), "127.0.0.1", port));
                    }
                    ch.pipeline().addLast(new MqttDecoder(1024 * 1024), MqttEncoder.INSTANCE,
                        new SimpleChannelInboundHandler<MqttMessage>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
                                if (msg instanceof MqttPublishMessage publish) {
                                    received.add(new ReceivedPublish(
                                        publish.variableHeader().topicName(), ByteBufUtil.getBytes(publish.payload())
                                    ));
                                } else {
                                    received.add(msg);
                                }
                            }
                        });
                }
            })
            .connect("127.0.0.1", port).sync().channel();
    }

    public static MqttConnectMessage connect(String clientId, String jwt, int keepAliveSeconds) {
        return connect(MqttVersion.MQTT_3_1_1, clientId, jwt, keepAliveSeconds);
    }

    public static MqttConnectMessage connect(MqttVersion version, String clientId, String jwt, int keepAliveSeconds) {
        MqttMessageBuilders.ConnectBuilder builder = MqttMessageBuilders.connect()
            .protocolVersion(version)
            .clientId(clientId)
            .keepAlive(keepAliveSeconds)
            .cleanSession(true);
        if (jwt != null) {
            builder.username(clientId).password(jwt.getBytes(StandardCharsets.UTF_8));
        }
        return builder.build();
    }

    public static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId, byte[] payload) {
        return MqttMessageBuilders.publish()
            .topicName(topic)
            .qos(qos)
            .messageId(packetId)
            .payload(Unpooled.wrappedBuffer(payload))
            .build();
    }

    /** 多个报文一次冲刷，落在同一 TCP 段里，用来模拟终端不等 CONNACK 的连发。 */
    public void send(MqttMessage... messages) throws InterruptedException {
        for (MqttMessage message : messages) {
            channel.write(message);
        }
        channel.flush();
    }

    public <T> T expect(Class<T> type) throws InterruptedException {
        Object next = received.poll(5, TimeUnit.SECONDS);
        if (next == null) {
            throw new AssertionError("expected " + type.getSimpleName() + " but nothing arrived within 5s");
        }
        return type.cast(next);
    }

    public Object poll(long millis) throws InterruptedException {
        return received.poll(millis, TimeUnit.MILLISECONDS);
    }

    public boolean awaitClosedByServer() throws InterruptedException {
        return channel.closeFuture().await(5, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws InterruptedException {
        channel.close().sync();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='ConnectionFlowTest,IngressBudgetTest,MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java`：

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
    int handshakeTimeoutSeconds
) {
    /** workerThreads 为 0 时由 Netty 按 CPU 核数决定。port 为 0 时由系统分配，仅用于测试。 */
    public static BrokerNettyConfig defaults(String host, int port) {
        return new BrokerNettyConfig(
            host,
            port,
            1,
            0,
            4096,
            32 * 1024,
            32 * 1024,
            256,
            2048,
            64 * 1024,
            128 * 1024,
            32 * 1024,
            64 * 1024,
            30,
            300,
            10
        );
    }

    public BrokerNettyConfig withLimits(int maxMqttFrameBytes, int minKeepAliveSeconds, int maxKeepAliveSeconds) {
        return new BrokerNettyConfig(
            host, port, bossThreads, workerThreads, soBacklog, soRcvBufBytes, soSndBufBytes,
            minRecvBufBytes, initialRecvBufBytes, maxRecvBufBytes, maxMqttFrameBytes,
            writeBufferLowWaterMark, writeBufferHighWaterMark, minKeepAliveSeconds, maxKeepAliveSeconds,
            handshakeTimeoutSeconds
        );
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java
package com.aiot.broker.transport;

import com.aiot.broker.session.SessionActor.Delivery;
import com.aiot.common.model.IngressPriority;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** 仅 EventLoop 调用。额度从复制前一直持有到 QoS 0 首写完成或 QoS 1 ACK 写完。 */
final class ChannelFlow {
    private record Pending(IngressBudget.Window.Permit permit, ScheduledFuture<?> timer) {
        void release() {
            timer.cancel(false);
            permit.close();
        }
    }

    private final ChannelHandlerContext ctx;
    private final IngressBudget budget;
    private final IngressBudget.Window window;
    private final Runnable fail;
    private final Map<Delivery, Pending> pending = new HashMap<>();
    private final EnumSet<IngressPriority> paused = EnumSet.noneOf(IngressPriority.class);
    private long nextTicket;
    private ScheduledFuture<?> resumeCheck;
    private ScheduledFuture<?> pauseTimeout;

    ChannelFlow(ChannelHandlerContext ctx, IngressBudget budget, Runnable fail) {
        this.ctx = ctx;
        this.budget = budget;
        window = budget.window();
        this.fail = fail;
    }

    Delivery admit(IngressPriority priority, int bytes, Integer packetId, long receivedNanos) {
        long deadline = receivedNanos + budget.timeoutNanos();
        long remaining = deadline - System.nanoTime();
        var permit = remaining > 0 ? window.tryAcquire(priority, bytes) : null;
        if (permit == null) {
            if (packetId != null) {
                fail.run();
                return null;
            }
            budget.dropQos0();
        }
        if (window.atLeast(priority, 80)) {
            paused.add(priority);
            refreshReads();
        }
        if (permit == null) return null;
        Delivery delivery = new Delivery(++nextTicket, packetId, deadline);
        try {
            pending.put(delivery, new Pending(permit, ctx.executor().schedule(fail, remaining, TimeUnit.NANOSECONDS)));
            return delivery;
        } catch (RuntimeException rejected) {
            permit.close();
            throw rejected;
        }
    }

    void complete(Delivery delivery, boolean success) {
        if (!pending.containsKey(delivery)) return;
        if (delivery.packetId() == null) {
            if (!success) budget.dropQos0();
            release(delivery);
            return;
        }
        if (!success || delivery.expired() || !ctx.channel().isWritable()) {
            fail.run();
            return;
        }
        ctx.writeAndFlush(new MqttPubAckMessage(
            new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
            MqttMessageIdVariableHeader.from(delivery.packetId())
        )).addListener(result -> {
            if (result.isSuccess()) release(delivery);
            else fail.run();
        });
    }

    private void release(Delivery delivery) {
        Pending entry = pending.remove(delivery);
        if (entry != null) {
            entry.release();
            refreshReads();
        }
    }

    void refreshReads() {
        if (!ctx.channel().isActive()) return;
        paused.removeIf(priority -> !window.atLeast(priority, 60));
        boolean ready = paused.isEmpty() && ctx.channel().isWritable();
        ctx.channel().config().setAutoRead(ready);
        if (ready) {
            cancelChecks();
        } else if (pauseTimeout == null) {
            // 节点水位可能由其他连接归还，不能只靠本连接的 Kafka 回调来唤醒。
            resumeCheck = ctx.executor().scheduleWithFixedDelay(this::refreshReads, 50, 50, TimeUnit.MILLISECONDS);
            pauseTimeout = ctx.executor().schedule(fail, budget.timeoutNanos(), TimeUnit.NANOSECONDS);
        }
    }

    void close() {
        cancelChecks();
        pending.values().forEach(Pending::release);
        pending.clear();
    }

    private void cancelChecks() {
        if (pauseTimeout != null) {
            resumeCheck.cancel(false);
            pauseTimeout.cancel(false);
            pauseTimeout = null;
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java
package com.aiot.broker.transport;

import com.aiot.broker.cluster.RevocationCheck;
import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.auth.DeviceJwtVerifier;
import org.apache.pekko.actor.typed.ActorRef;

import java.time.Clock;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/** 每条连接的 Handler 共享的依赖。 */
public record ConnectionServices(
    BrokerNettyConfig config,
    DeviceJwtVerifier verifier,
    RevocationCheck revocations,
    SessionDirectory directory,
    ActorRef<SessionSupervisor.Command> supervisor,
    Clock clock,
    Supplier<CompletionStage<Boolean>> accepting,
    IngressBudget budget
) {}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java
package com.aiot.broker.transport;

import com.aiot.common.model.IngressPriority;

import java.time.Duration;
import java.util.EnumMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/** 每节点一份。各等级独立 CAS，条数和字节作为同一快照更新，不阻塞 EventLoop。 */
public final class IngressBudget {
    public record Limits(int localCount, int localBytes, int nodeCount, int nodeBytes) {
        public Limits {
            if (localCount <= 0 || localBytes <= 0 || nodeCount <= 0 || nodeBytes <= 0) {
                throw new IllegalArgumentException("limits must be positive");
            }
        }
    }

    private record Usage(int count, int bytes) {}
    private final class Lane {
        final Limits limits;
        final AtomicReference<Usage> used = new AtomicReference<>(new Usage(0, 0));

        Lane(Limits limits) {
            this.limits = limits;
        }

        boolean take(int bytes) {
            Usage before;
            do {
                before = used.get();
                if (before.count >= limits.nodeCount || bytes > limits.nodeBytes - before.bytes) return false;
            } while (!used.compareAndSet(before, new Usage(before.count + 1, before.bytes + bytes)));
            return true;
        }
    }

    private final EnumMap<IngressPriority, Lane> lanes = new EnumMap<>(IngressPriority.class);
    private final int maxCount;
    private final long timeoutNanos;
    private final LongAdder dropped = new LongAdder();

    public static IngressBudget defaults(int maxCount) {
        int quarter = Math.max(1, maxCount / 4);
        int mib = 1024 * 1024;
        return new IngressBudget(maxCount, Duration.ofSeconds(20),
            new Limits(quarter, mib / 2, 4096, 32 * mib),
            new Limits(Math.max(1, maxCount - 2 * quarter), 2 * mib, 8192, 96 * mib),
            new Limits(quarter, mib, 2048, 32 * mib));
    }

    public IngressBudget(int maxCount, Duration timeout, Limits control, Limits telemetry, Limits history) {
        if (maxCount <= 0 || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("window and timeout must be positive");
        }
        this.maxCount = maxCount;
        timeoutNanos = timeout.toNanos();
        lanes.put(IngressPriority.CONTROL, new Lane(control));
        lanes.put(IngressPriority.TELEMETRY, new Lane(telemetry));
        lanes.put(IngressPriority.HISTORY, new Lane(history));
    }

    public long droppedQos0() { return dropped.sum(); }
    public int inFlight(IngressPriority priority) { return lanes.get(priority).used.get().count; }
    public int inFlightBytes(IngressPriority priority) { return lanes.get(priority).used.get().bytes; }
    void dropQos0() { dropped.increment(); }
    long timeoutNanos() { return timeoutNanos; }
    Window window() { return new Window(); }

    /** Window 和 Permit 只由所属 EventLoop 申请、检查和归还。 */
    final class Window {
        private final int[] counts = new int[lanes.size()];
        private final int[] sizes = new int[lanes.size()];
        private int total;

        Permit tryAcquire(IngressPriority priority, int bytes) {
            Lane lane = lanes.get(priority);
            int i = priority.ordinal();
            if (bytes < 0 || total >= maxCount || counts[i] >= lane.limits.localCount
                || bytes > lane.limits.localBytes - sizes[i] || !lane.take(bytes)) return null;
            counts[i]++;
            sizes[i] += bytes;
            total++;
            return new Permit(i, lane, bytes);
        }

        boolean atLeast(IngressPriority priority, int percent) {
            int i = priority.ordinal();
            Lane lane = lanes.get(priority);
            Limits limits = lane.limits;
            Usage node = lane.used.get();
            return total * 100L >= (long) maxCount * percent
                || counts[i] * 100L >= (long) limits.localCount * percent
                || sizes[i] * 100L >= (long) limits.localBytes * percent
                || node.count * 100L >= (long) limits.nodeCount * percent
                || node.bytes * 100L >= (long) limits.nodeBytes * percent;
        }

        final class Permit implements AutoCloseable {
            private final int i;
            private final Lane lane;
            private final int bytes;
            private boolean released;

            Permit(int i, Lane lane, int bytes) {
                this.i = i;
                this.lane = lane;
                this.bytes = bytes;
            }

            @Override
            public void close() {
                if (released) return;
                released = true;
                counts[i]--;
                sizes[i] -= bytes;
                total--;
                lane.used.updateAndGet(old -> new Usage(old.count - 1, old.bytes - bytes));
            }
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java
package com.aiot.broker.transport;

import com.aiot.broker.config.BrokerNettyConfig;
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
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.IdleStateHandler;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public final class MqttBrokerServer implements AutoCloseable {

    private final ConnectionServices services;
    private final SslContext sslContext;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    /** sslContext 为 null 时监听明文端口，只用于测试或 TLS 已在可信边界终止的环境。 */
    public MqttBrokerServer(ConnectionServices services, SslContext sslContext) {
        this.services = services;
        this.sslContext = sslContext;
    }

    public int start() throws InterruptedException {
        BrokerNettyConfig config = services.config();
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
                    if (sslContext != null) {
                        SslHandler ssl = sslContext.newHandler(ch.alloc());
                        ssl.setHandshakeTimeout(config.handshakeTimeoutSeconds(), TimeUnit.SECONDS);
                        ch.pipeline().addLast("ssl", ssl);
                    }
                    // CONNECT 完成前用握手超时兜底，建连后替换为 1.5 倍 Keep Alive
                    ch.pipeline().addLast(
                        "idleHandler",
                        new IdleStateHandler(config.handshakeTimeoutSeconds(), 0, 0, TimeUnit.SECONDS)
                    );
                    ch.pipeline().addLast("mqttDecoder", new MqttDecoder(config.maxMqttFrameBytes()));
                    ch.pipeline().addLast("mqttEncoder", MqttEncoder.INSTANCE);
                    ch.pipeline().addLast("mqttHandler", new MqttConnectionHandler(services));
                }
            });

        this.serverChannel = bootstrap.bind(config.host(), config.port()).sync().channel();
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    /** 停止接受新连接，存量连接保持不动。 */
    public void stopAccepting() {
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
    }

    @Override
    public void close() {
        stopAccepting();
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java
package com.aiot.broker.transport;

import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.InvalidTokenException;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.SessionKey;
import com.aiot.contract.v1.DisconnectReason;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import org.apache.pekko.actor.typed.ActorRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Inet6Address;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;

/**
 * 一条 MQTT 连接的入站处理。全部逻辑运行在该连接的 EventLoop 上，不做任何阻塞调用：
 * JWT 在内存中验签，会话目录注册是异步的，注册完成前暂停读取。
 */
public final class MqttConnectionHandler extends SimpleChannelInboundHandler<MqttMessage> {

    private static final Logger log = LoggerFactory.getLogger(MqttConnectionHandler.class);

    private enum State { AWAITING_CONNECT, REGISTERING, CONNECTED, REJECTED }

    private static final int MAX_PACKETS_BEHIND_CONNECT = 16;
    private static final AtomicLong REGISTRATION_ORDERS = new AtomicLong();

    private final ConnectionServices services;
    private final IngressTopicClassifier classifier = new IngressTopicClassifier();
    // MQTT 3.1.1 允许终端不等 CONNACK 就紧跟 CONNECT 发送报文，目录注册完成前先暂存
    private final ArrayDeque<MqttMessage> packetsBehindConnect = new ArrayDeque<>();

    private State state = State.AWAITING_CONNECT;
    private SessionKey sessionKey;
    private SessionContext session;
    private TopicAcl acl;
    private UUID connectionId;
    private long queuedBytesBehindConnect;
    private DisconnectReason closeReason = DisconnectReason.CONNECTION_LOST;
    private ChannelFlow flow;
    private final ChannelSink sink = new ChannelSink();

    public MqttConnectionHandler(ConnectionServices services) {
        super(true); // autoRelease=true 确保入站 MqttPublishMessage 的 ByteBuf 成对释放
        this.services = services;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        if (msg.decoderResult().isFailure()) {
            closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
            return;
        }
        switch (state) {
            case AWAITING_CONNECT -> {
                if (msg.fixedHeader().messageType() == MqttMessageType.CONNECT) {
                    handleConnect(ctx, (MqttConnectMessage) msg);
                } else {
                    ctx.close();
                }
            }
            case REGISTERING -> {
                int payloadBytes = payloadBytes(msg);
                if (packetsBehindConnect.size() >= MAX_PACKETS_BEHIND_CONNECT
                    || queuedBytesBehindConnect + payloadBytes > 2L * services.config().maxMqttFrameBytes()) {
                    closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
                } else {
                    packetsBehindConnect.add(ReferenceCountUtil.retain(msg));
                    queuedBytesBehindConnect += payloadBytes;
                }
            }
            case CONNECTED -> dispatch(ctx, msg);
            case REJECTED -> {
                // 已回拒绝码并在关闭途中，同一批读到的后续报文一律丢弃，不给第二次尝试的机会
            }
        }
    }

    private void dispatch(ChannelHandlerContext ctx, MqttMessage msg) {
        switch (msg.fixedHeader().messageType()) {
            case PUBLISH -> handlePublish(ctx, (MqttPublishMessage) msg);
            case SUBSCRIBE -> handleSubscribe(ctx, (MqttSubscribeMessage) msg);
            case UNSUBSCRIBE -> ctx.writeAndFlush(
                MqttMessageBuilders.unsubAck()
                    .packetId(((MqttUnsubscribeMessage) msg).variableHeader().messageId())
                    .build()
            );
            case PINGREQ -> ctx.writeAndFlush(new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0)
            ));
            case DISCONNECT -> closeWith(ctx, DisconnectReason.NORMAL_DISCONNECT);
            // 第二个 CONNECT、QoS 2 流程等首版未实现的报文一律断开，不静默降级
            default -> closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
        }
    }

    private void handleConnect(ChannelHandlerContext ctx, MqttConnectMessage msg) {
        int protocolLevel = msg.variableHeader().version();
        if (protocolLevel != MqttVersion.MQTT_3_1_1.protocolLevel()) {
            reject(ctx, protocolLevel == MqttVersion.MQTT_5.protocolLevel()
                ? MqttConnectReturnCode.CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION
                : MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }
        // 首版只接受 Clean Session=1，并拒绝遗嘱；持久会话与遗嘱语义不在接入子集内
        if (!msg.variableHeader().isCleanSession() || msg.variableHeader().isWillFlag()) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }
        String clientId = msg.payload().clientIdentifier();
        int keepAlive = msg.variableHeader().keepAliveTimeSeconds();
        if (clientId == null || clientId.isBlank()
            || keepAlive < services.config().minKeepAliveSeconds()
            || keepAlive > services.config().maxKeepAliveSeconds()) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED);
            return;
        }
        byte[] password = msg.payload().passwordInBytes();
        if (password == null || password.length == 0) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
            return;
        }
        DeviceClaims claims;
        try {
            claims = services.verifier().verify(new String(password, StandardCharsets.UTF_8), services.clock().instant());
        } catch (InvalidTokenException invalid) {
            log.debug("CONNECT rejected for clientId={}: {}", clientId, invalid.reason());
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
            return;
        }
        // Client ID 必须等于 JWT 的 endpointId，一台终端同一时刻只有一个会话键
        if (!clientId.equals(claims.endpointId()) || services.revocations().isRevoked(claims.endpointId(), claims.jti())) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED);
            return;
        }

        this.state = State.REGISTERING;
        this.sessionKey = new SessionKey(claims.scope(), clientId);
        this.acl = new TopicAcl(claims);
        this.connectionId = IdGenerator.nextUuidV7();
        // 目录返回前不读取后续报文，避免终端紧跟 CONNECT 发出的 PUBLISH 在会话建立前到达
        ctx.channel().config().setAutoRead(false);
        try {
            services.accepting().get().whenComplete((ok, acceptingError) ->
                ctx.executor().execute(() -> {
                    if (acceptingError != null || !Boolean.TRUE.equals(ok)) {
                        reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
                        return;
                    }
                    try {
                        services.directory().register(sessionKey, connectionId).whenComplete((registration, error) ->
                            ctx.executor().execute(() -> onRegistered(ctx, claims, keepAlive, registration, error)));
                    } catch (RuntimeException e) {
                        onRegistered(ctx, claims, keepAlive, null, e);
                    }
                }));
        } catch (RuntimeException e) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
        }
    }

    private void onRegistered(
        ChannelHandlerContext ctx, DeviceClaims claims, int keepAlive, Registration registration, Throwable error
    ) {
        Channel ch = ctx.channel();
        if (error != null) {
            // Redis 不可用：不接受新连接，让终端退避后重试；存量连接不受影响
            log.warn("Session directory unavailable, refusing CONNECT of {}: {}", sessionKey.canonicalKey(), error.toString());
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE);
            return;
        }
        if (!ch.isActive()) {
            services.directory().unregister(sessionKey, registration.epoch(), connectionId);
            return;
        }
        this.session = new SessionContext(
            sessionKey,
            registration.epoch(),
            connectionId,
            REGISTRATION_ORDERS.incrementAndGet(),
            claims.productId(),
            claims.productRevision(),
            formatRemoteAddress(ch.remoteAddress()),
            keepAlive
        );
        this.state = State.CONNECTED;
        this.flow = new ChannelFlow(ctx, services.budget(), () -> closeWith(ctx, DisconnectReason.PERSIST_FAILED));
        long readerIdleSeconds = Math.round(keepAlive * 1.5);
        ctx.pipeline().replace("idleHandler", "idleHandler", new IdleStateHandler(readerIdleSeconds, 0, 0, TimeUnit.SECONDS));

        // CONNACK 与 CONNECT 后暂存报文的派发推迟到 SessionActor.opened()，避免 Actor 未就绪时丢失首批 PUBLISH
        services.supervisor().tell(new SessionSupervisor.OpenSession(session, sink.bind(ctx)));
    }

    private void onSessionOpened(ChannelHandlerContext ctx) {
        if (state != State.CONNECTED || !ctx.channel().isActive()) {
            return;
        }
        ctx.writeAndFlush(connAck(MqttConnectReturnCode.CONNECTION_ACCEPTED));
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            try {
                if (ctx.channel().isActive()) {
                    dispatch(ctx, queued);
                }
            } finally {
                ReferenceCountUtil.release(queued);
            }
        }
        queuedBytesBehindConnect = 0;
        flow.refreshReads();
    }

    private void handlePublish(ChannelHandlerContext ctx, MqttPublishMessage msg) {
        String topic = msg.variableHeader().topicName();
        MqttQoS qos = msg.fixedHeader().qosLevel();
        if (qos == MqttQoS.EXACTLY_ONCE || msg.fixedHeader().isRetain()) {
            closeWith(ctx, DisconnectReason.PROTOCOL_ERROR);
            return;
        }
        if (!acl.canPublish(topic)) {
            // MQTT 3.1.1 没有发布拒绝报文，越权发布只能断开
            closeWith(ctx, DisconnectReason.NOT_AUTHORIZED);
            return;
        }
        // 校时快路径：Broker 本地直回，不经过 Kafka 与 SessionActor
        if (qos == MqttQoS.AT_MOST_ONCE && MqttTimeSyncHandler.isTimeSyncTopic(topic)) {
            MqttTimeSyncHandler.replyFastPath(ctx, topic, msg.payload());
            return;
        }
        if (session == null || !sink.isOpen()) {
            return;
        }
        IngressPriority priority = classifier.classify(topic);
        Integer packetId = (qos == MqttQoS.AT_LEAST_ONCE) ? msg.variableHeader().packetId() : null;
        ByteBuf buf = msg.payload();
        int bytes = buf.readableBytes();
        long receivedNanos = System.nanoTime();
        SessionActor.Delivery delivery = flow.admit(priority, bytes, packetId, receivedNanos);
        if (delivery == null) {
            return;
        }
        // 跨入 Actor 邮箱前复制为独占字节数组，入站 ByteBuf 由 autoRelease 释放
        byte[] copy = new byte[bytes];
        buf.getBytes(buf.readerIndex(), copy);
        Instant receivedAt = services.clock().instant();
        sink.actor().tell(new SessionActor.InboundPublish(
            session, delivery, priority, topic, msg.fixedHeader().isDup(), receivedAt, copy
        ));
    }

    /** 下行主题按产品模板隐式订阅，SUBSCRIBE 只校验范围并应答，不改变路由。 */
    private void handleSubscribe(ChannelHandlerContext ctx, MqttSubscribeMessage msg) {
        MqttMessageBuilders.SubAckBuilder subAck = MqttMessageBuilders.subAck().packetId(msg.variableHeader().messageId());
        for (MqttTopicSubscription subscription : msg.payload().topicSubscriptions()) {
            if (!acl.canSubscribe(subscription.topicFilter())) {
                subAck.addGrantedQos(MqttQoS.FAILURE);
            } else if (subscription.qualityOfService() == MqttQoS.AT_MOST_ONCE) {
                subAck.addGrantedQos(MqttQoS.AT_MOST_ONCE);
            } else {
                // MQTT 3.1.1 允许把 QoS 2 订阅降到 QoS 1；首版不支持 QoS 2 发布
                subAck.addGrantedQos(MqttQoS.AT_LEAST_ONCE);
            }
        }
        ctx.writeAndFlush(subAck.build());
    }

    private void reject(ChannelHandlerContext ctx, MqttConnectReturnCode code) {
        this.state = State.REJECTED;
        releaseQueued();
        ctx.writeAndFlush(connAck(code)).addListener(f -> ctx.close());
    }

    private static MqttConnAckMessage connAck(MqttConnectReturnCode code) {
        // 会话只活在连接内，Session Present 恒为 0
        return MqttMessageBuilders.connAck().returnCode(code).sessionPresent(false).build();
    }

    private void closeWith(ChannelHandlerContext ctx, DisconnectReason reason) {
        this.closeReason = reason;
        ctx.close();
    }

    private void releaseQueued() {
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            ReferenceCountUtil.release(queued);
        }
        queuedBytesBehindConnect = 0;
    }

    private static int payloadBytes(MqttMessage msg) {
        if (msg instanceof MqttPublishMessage publish) {
            return publish.payload().readableBytes();
        }
        return 0;
    }

    /** IPv6 地址加方括号，避免与端口的冒号混淆。 */
    static String formatRemoteAddress(SocketAddress address) {
        if (address instanceof InetSocketAddress inet && inet.getAddress() != null) {
            String host = inet.getAddress().getHostAddress();
            return (inet.getAddress() instanceof Inet6Address ? "[" + host + "]" : host) + ":" + inet.getPort();
        }
        return String.valueOf(address);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent) {
            // 握手超时或读空闲超过 1.5 倍 Keep Alive：直接关闭释放 fd，防止 CLOSE_WAIT 堆积
            closeWith(ctx, DisconnectReason.KEEPALIVE_TIMEOUT);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        releaseQueued();
        if (flow != null) {
            flow.close();
        }
        sink.markClosed();
        if (state == State.CONNECTED && session != null) {
            ActorRef<SessionActor.Command> actor = sink.actorOrNull();
            if (actor != null) {
                actor.tell(new SessionActor.DisconnectRequested(session, closeReason));
            } else {
                // Actor 尚未 opened：补偿目录，避免假在线
                services.directory().unregister(session.sessionKey(), session.epoch(), session.connectionId());
            }
        }
        state = State.REJECTED;
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("Closing MQTT channel due to exception: {}", cause.toString());
        closeWith(ctx, cause instanceof DecoderException ? DisconnectReason.PROTOCOL_ERROR : DisconnectReason.CONNECTION_LOST);
    }

    /** SessionActor 写回本连接的出口。所有写操作切回 EventLoop。 */
    private final class ChannelSink implements SessionActor.OutboundFrameSink {
        private final AtomicBoolean open = new AtomicBoolean(true);
        private volatile ChannelHandlerContext ctx;
        private volatile ActorRef<SessionActor.Command> actor;

        ChannelSink bind(ChannelHandlerContext bound) {
            this.ctx = bound;
            return this;
        }

        ActorRef<SessionActor.Command> actor() {
            ActorRef<SessionActor.Command> ref = actor;
            if (ref == null) {
                throw new IllegalStateException("session actor not opened yet");
            }
            return ref;
        }

        ActorRef<SessionActor.Command> actorOrNull() {
            return actor;
        }

        void markClosed() {
            open.set(false);
        }

        @Override
        public void opened(ActorRef<SessionActor.Command> ref) {
            this.actor = ref;
            ChannelHandlerContext bound = ctx;
            if (bound != null) {
                bound.executor().execute(() -> onSessionOpened(bound));
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public void complete(SessionActor.Delivery delivery, boolean success) {
            ChannelHandlerContext bound = ctx;
            if (bound == null) {
                return;
            }
            bound.executor().execute(() -> {
                if (!open.get() || flow == null) {
                    return;
                }
                flow.complete(delivery, success);
            });
        }

        @Override
        public void closeConnection(DisconnectReason reason) {
            ChannelHandlerContext bound = ctx;
            if (bound == null) {
                return;
            }
            bound.executor().execute(() -> {
                Channel ch = bound.channel();
                if (open.get() && ch.isActive()) {
                    closeReason = reason;
                    ch.close();
                }
            });
        }
    }
}
```

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='ConnectionFlowTest,IngressBudgetTest,MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 28, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/IngressBudget.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java \
  aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/ConnectionFlowTest.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/IngressBudgetTest.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java \
  aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java
git diff --cached --check
git commit -m "feat: Netty 接入、复制前准入与背压"
```

---

### Task 12: 启动、停机与真实依赖联调

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`
- Create: `aiot-broker/src/main/resources/application.yml`
- Create: `aiot-broker/src/main/resources/logback-spring.xml`
- Test: `aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java`

**Interfaces:**
- Consumes: Task 1～11 的 Broker 组件、Spring Boot 生命周期、真实 Valkey 和单节点 Kafka 容器。
- Produces: `BrokerProperties`、`BrokerApplication`、`BrokerRuntime.start()` / `stop()` / `mqttPort()` 与运行配置。

端到端比对目录、Kafka 头和两条会话事件的连接标识；核对修订号、线路字节与拒绝条件。消费者不能依靠跨 Topic 抵达顺序推断连接归属。

- [ ] **Step 1: 先创建测试与所需夹具**

创建 `aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
package com.aiot.broker;

import com.aiot.broker.config.BrokerProperties;
import com.aiot.broker.transport.MqttTestClient;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.EcKeys;
import com.aiot.common.id.IdGenerator;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.netty.handler.codec.mqtt.MqttConnAckMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** 用真实的 Valkey 与 Kafka 验证整条链路：JWT 建连、目录登记、分级首写、会话事件与停机清理。 */
@Testcontainers
@SpringBootTest
class BrokerApplicationTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.1.0");

    private static RedisClient redisClient;
    private static StatefulRedisConnection<String, String> redisConnection;
    private static DeviceJwtIssuer issuer;

    @Autowired
    BrokerRuntime runtime;

    @DynamicPropertySource
    static void brokerProperties(DynamicPropertyRegistry registry) throws Exception {
        String redisUri = "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379);
        redisClient = RedisClient.create(redisUri);
        redisConnection = redisClient.connect();

        // Broker 启动前必须已有公钥：这里模拟运维把 Bootstrap 的验签公钥发布到 Redis
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = generator.generateKeyPair();
        redisConnection.sync().hset("aiot:jwt:keys", "k1", EcKeys.toBase64(keyPair.getPublic()));
        issuer = new DeviceJwtIssuer("k1", (ECPrivateKey) keyPair.getPrivate());

        registry.add("aiot.broker.node-id", () -> "broker-it");
        registry.add("aiot.broker.mqtt-host", () -> "127.0.0.1");
        registry.add("aiot.broker.mqtt-port", () -> "0");
        registry.add("aiot.broker.tls-enabled", () -> "false");
        registry.add("aiot.broker.redis-uri", () -> redisUri);
        registry.add("aiot.broker.kafka-bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @AfterAll
    static void closeRedis() {
        redisConnection.close();
        redisClient.shutdown();
    }

    @Test
    void deviceConnectsWithJwtAndItsUplinkAndSessionEventsReachKafka() throws Exception {
        RedisCommands<String, String> redis = redisConnection.sync();
        assertNotNull(redis.get("aiot:node:broker-it:hb"), "node heartbeat must be written at startup");
        String bootId = redis.get("aiot:node:broker-it:hb");

        String jwt = issuer.issue(new DeviceClaims(
            "tbox-017", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-1", Instant.now().plusSeconds(600)
        ));
        byte[] frame = {0x23, 0x23, 0x02, (byte) 0xFE};
        long epoch;
        UUID connectionId;

        try (MqttTestClient client = new MqttTestClient(runtime.mqttPort())) {
            client.send(MqttTestClient.connect("tbox-017", jwt, 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );

            Map<String, String> entry = redis.hgetall("aiot:session:prod:tbox-017");
            assertEquals("broker-it", entry.get("node"));
            assertEquals(bootId, entry.get("boot"));
            epoch = Long.parseLong(entry.get("epoch"));
            connectionId = UUID.fromString(entry.get("connectionId"));
            assertEquals(7, connectionId.version());
            assertTrue(redis.sismember("aiot:node:broker-it:" + bootId + ":sessions", "prod:tbox-017"));

            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-017/up/telemetry", MqttQoS.AT_LEAST_ONCE, 7, frame));
            assertEquals(7, client.expect(MqttPubAckMessage.class).variableHeader().messageId());

            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0)));
            assertTrue(client.awaitClosedByServer());
        }

        List<ConsumerRecord<String, byte[]>> telemetry = consume("aiot.ingress.telemetry.v1", "prod:tbox-017", 1);
        ConsumerRecord<String, byte[]> uplink = telemetry.getFirst();
        assertEquals("prod:tbox-017", uplink.key());
        assertArrayEquals(frame, uplink.value());
        assertEquals("uplink", header(uplink, "kind"));
        assertEquals("aiot/v1/prod/tbox-017/up/telemetry", header(uplink, "mqttTopic"));
        assertEquals(Long.toString(epoch), header(uplink, "epoch"));
        assertEquals("tbox-m1", header(uplink, "productId"));
        assertEquals("tbox-m1-r3", header(uplink, "productRevision"));
        assertArrayEquals(IdGenerator.toBytes(connectionId), uplink.headers().lastHeader("connectionId").value());

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tbox-017", 2);
        SessionEvent online = session(control, SessionEventType.ONLINE);
        SessionEvent offline = session(control, SessionEventType.OFFLINE);
        assertArrayEquals(IdGenerator.toBytes(connectionId), online.getConnectionId().toByteArray());
        assertEquals(online.getConnectionId(), offline.getConnectionId());
        assertNotEquals(online.getEventId(), offline.getEventId());
        assertEquals("session", header(control.get(0), "kind"));
        assertEquals("prod:tbox-017", control.get(0).key());
        assertEquals(SessionEventType.ONLINE, online.getType());
        assertEquals(epoch, online.getEpoch());
        assertEquals("broker-it", online.getNodeId());
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(epoch, offline.getEpoch());
        assertEquals(DisconnectReason.NORMAL_DISCONNECT, offline.getReason());

        assertEquals(Map.of("epoch", Long.toString(epoch)), awaitOwnerCleared(redis));
    }

    @Test
    void stoppingTheBrokerReportsRemainingSessionsAsBrokerShutdownAndRemovesItsHeartbeat() throws Exception {
        RedisCommands<String, String> redis = redisConnection.sync();
        BrokerRuntime second = new BrokerRuntime(properties("broker-it-2", false));
        second.start();
        String jwt = issuer.issue(new DeviceClaims(
            "tbox-018", "prod", "tbox-m1", "tbox-m1-r3", 1L, "jti-2", Instant.now().plusSeconds(600)
        ));

        try (MqttTestClient client = new MqttTestClient(second.mqttPort())) {
            client.send(MqttTestClient.connect("tbox-018", jwt, 60));
            assertEquals(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,
                client.expect(MqttConnAckMessage.class).variableHeader().connectReturnCode()
            );
            assertNotNull(redis.get("aiot:node:broker-it-2:hb"));

            second.stop();

            assertTrue(client.awaitClosedByServer());
        }

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tbox-018", 2);
        SessionEvent offline = session(control, SessionEventType.OFFLINE);
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(DisconnectReason.BROKER_SHUTDOWN, offline.getReason());
        assertNull(redis.get("aiot:node:broker-it-2:hb"));
        assertFalse(redis.hgetall("aiot:session:prod:tbox-018").containsKey("node"));
    }

    @Test
    void refusesToStartWithTlsEnabledButNoCertificate() {
        BrokerRuntime misconfigured = new BrokerRuntime(properties("broker-it-3", true));

        IllegalStateException failure = assertThrows(IllegalStateException.class, misconfigured::start);
        assertTrue(failure.getMessage().contains("tls-certificate"));
    }

    private static BrokerProperties properties(String nodeId, boolean tlsEnabled) {
        return new BrokerProperties(
            nodeId, "127.0.0.1", 0, tlsEnabled, "", "",
            "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379), Duration.ofSeconds(2),
            KAFKA.getBootstrapServers(), 1000, 10000, 131072, 30, 300, 64,
            Duration.ofSeconds(5), Duration.ofSeconds(15), Duration.ofSeconds(2)
        );
    }

    private static Map<String, String> awaitOwnerCleared(RedisCommands<String, String> redis) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        Map<String, String> entry = redis.hgetall("aiot:session:prod:tbox-017");
        while (entry.containsKey("node") && System.nanoTime() < deadline) {
            Thread.sleep(20);
            entry = redis.hgetall("aiot:session:prod:tbox-017");
        }
        return entry;
    }

    private static SessionEvent session(List<ConsumerRecord<String, byte[]>> records, SessionEventType type)
        throws Exception {
        for (ConsumerRecord<String, byte[]> record : records) {
            SessionEvent event = SessionEvent.parseFrom(record.value());
            assertArrayEquals(event.getEventId().toByteArray(), record.headers().lastHeader("eventId").value());
            if (event.getType() == type) {
                return event;
            }
        }
        throw new AssertionError("missing " + type);
    }

    private static List<ConsumerRecord<String, byte[]>> consume(String topic, String key, int expected) {
        Map<String, Object> config = Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
            ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName()
        );
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (key.equals(record.key())) {
                        records.add(record);
                    }
                });
            }
        }
        assertEquals(expected, records.size(), "records of " + key + " in " + topic);
        return records;
    }

    private static String header(ConsumerRecord<String, byte[]> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }
}
```

- [ ] **Step 2: 验证红灯，确认失败来自尚缺的实现**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerApplicationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：尚未创建本任务的实现类型（见上方 Create 清单）。

- [ ] **Step 3: 实现并接入本步接口**

创建 `aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java
package com.aiot.broker;

import com.aiot.broker.config.BrokerProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(BrokerProperties.class)
public class BrokerApplication {

    public static void main(String[] args) {
        SpringApplication.run(BrokerApplication.class, args);
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java
package com.aiot.broker;

import com.aiot.broker.cluster.JwtKeyRefresher;
import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.cluster.NodeRegistry;
import com.aiot.broker.cluster.RevocationCache;
import com.aiot.broker.config.BrokerNettyConfig;
import com.aiot.broker.config.BrokerProperties;
import com.aiot.broker.directory.RedisSessionDirectory;
import com.aiot.broker.ingress.KafkaIngressPublisher;
import com.aiot.broker.outbox.RedisSessionOutbox;
import com.aiot.broker.session.SessionServices;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.transport.ConnectionServices;
import com.aiot.broker.transport.IngressBudget;
import com.aiot.broker.transport.MqttBrokerServer;
import com.aiot.common.auth.DeviceJwtVerifier;
import com.aiot.common.id.IdGenerator;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.apache.pekko.actor.typed.ActorSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.File;
import java.net.InetAddress;
import java.time.Clock;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** 停机时限时等待首发，未确认的已登记事件由其他实例或重启后的本节点接管。 */
@Component
public class BrokerRuntime implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BrokerRuntime.class);

    private final BrokerProperties properties;

    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> redisConnection;
    private NodeRegistry nodeRegistry;
    private KafkaIngressPublisher publisher;
    private RedisSessionOutbox outbox;
    private ActorSystem<SessionSupervisor.Command> actorSystem;
    private MqttBrokerServer server;
    private ScheduledExecutorService scheduler;
    private volatile int mqttPort;
    private volatile boolean running;

    public BrokerRuntime(BrokerProperties properties) {
        this.properties = properties;
    }

    @Override
    public void start() {
        try {
            doStart();
            running = true;
        } catch (Exception e) {
            stop();
            throw new IllegalStateException("aiot-broker failed to start: " + e.getMessage(), e);
        }
    }

    private void doStart() throws Exception {
        SslContext sslContext = sslContext();
        NodeIdentity node = new NodeIdentity(
            properties.nodeId().isBlank() ? InetAddress.getLocalHost().getHostName() : properties.nodeId(),
            IdGenerator.nextUuidV7().toString()
        );

        redisClient = RedisClient.create(properties.redisUri());
        redisClient.setOptions(ClientOptions.builder()
            // Redis 断开时命令立即失败而不是排队，建连路径才能及时返回「服务不可用」
            .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
            .timeoutOptions(TimeoutOptions.enabled(properties.redisTimeout()))
            .build());
        redisConnection = redisClient.connect();
        RedisAsyncCommands<String, String> redis = redisConnection.async();

        DeviceJwtVerifier verifier = new DeviceJwtVerifier();
        JwtKeyRefresher keyRefresher = new JwtKeyRefresher(redis, verifier);
        RevocationCache revocations = new RevocationCache(redis, Clock.systemUTC());
        nodeRegistry = new NodeRegistry(redis, node, properties.heartbeatTtl());

        // 启动时必须先拿到公钥、吊销名单并写出首个心跳，否则宁可启动失败也不带着空状态接入终端
        if (await(keyRefresher.refresh()) == 0) {
            throw new IllegalStateException("no usable JWT public key in Redis hash aiot:jwt:keys");
        }
        await(revocations.refresh());
        await(nodeRegistry.beat());

        RedisSessionDirectory directory = new RedisSessionDirectory(redis, node);
        publisher = new KafkaIngressPublisher(properties.kafkaBootstrapServers(), properties.kafkaMaxInFlight());
        outbox = new RedisSessionOutbox(redis, publisher, properties.sessionOutboxCapacity());
        actorSystem = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(
                publisher, outbox, directory, node, properties.maxInFlightPerSession()
            )),
            "aiot-broker"
        );

        BrokerNettyConfig nettyConfig = BrokerNettyConfig.defaults(properties.mqttHost(), properties.mqttPort())
            .withLimits(properties.maxMqttFrameBytes(), properties.minKeepAliveSeconds(), properties.maxKeepAliveSeconds());
        server = new MqttBrokerServer(
            new ConnectionServices(nettyConfig, verifier, revocations, directory, actorSystem, Clock.systemUTC(),
                outbox::accepting, IngressBudget.defaults(properties.maxInFlightPerSession())),
            sslContext
        );
        mqttPort = server.start();

        scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("broker-sync").daemon(true).factory()
        );
        schedule("node heartbeat", properties.heartbeatInterval().toMillis(), () -> nodeRegistry.beat().thenAccept(continuous -> {
            if (!continuous) {
                log.warn("Node heartbeat was missing in Redis; directory entries of this node may have been treated as offline");
            }
        }));
        schedule("JWT key sync", properties.syncInterval().toMillis(), keyRefresher::refresh);
        schedule("revocation sync", properties.syncInterval().toMillis(), revocations::refresh);
        schedule("session outbox", 500, outbox::drain);
        schedule("directory cleanup", 500, () -> {
            directory.reconcile();
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        });

        log.info("aiot-broker started nodeId={} bootId={} mqttPort={} tls={}",
            node.nodeId(), node.bootId(), mqttPort, properties.tlsEnabled());
    }

    private SslContext sslContext() throws Exception {
        if (!properties.tlsEnabled()) {
            log.warn("MQTT listener runs WITHOUT TLS; only acceptable in tests or behind a trusted TLS terminator");
            return null;
        }
        if (properties.tlsCertificate().isBlank() || properties.tlsPrivateKey().isBlank()) {
            throw new IllegalStateException("aiot.broker.tls-certificate and tls-private-key are required when TLS is enabled");
        }
        return SslContextBuilder.forServer(new File(properties.tlsCertificate()), new File(properties.tlsPrivateKey())).build();
    }

    private void schedule(String name, long periodMs, Supplier<CompletionStage<?>> task) {
        var active = new java.util.concurrent.atomic.AtomicBoolean();
        scheduler.scheduleWithFixedDelay(() -> {
            if (!active.compareAndSet(false, true)) return;
            try {
                task.get().whenComplete((ignored, error) -> {
                    active.set(false);
                    if (error != null) log.warn("{} failed: {}", name, error.toString());
                });
            } catch (RuntimeException e) {
                active.set(false);
                log.warn("{} failed: {}", name, e.toString());
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    private <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(properties.redisTimeout().toMillis() + 1_000, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        if (server != null) {
            server.stopAccepting();
        }
        if (actorSystem != null) {
            // 先停会话：每个 SessionActor 在停止时写出下线事件并清除目录归属
            actorSystem.terminate();
            try {
                actorSystem.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Actor system did not terminate cleanly: {}", e.toString());
            }
        }
        if (server != null) {
            server.close();
        }
        if (outbox != null) {
            try {
                outbox.drain().toCompletableFuture().get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Session drain incomplete; registered events remain recoverable: {}", e.toString());
            }
        }
        if (publisher != null) {
            try {
                publisher.close();
            } catch (RuntimeException e) {
                log.warn("Kafka shutdown incomplete: {}", e.toString());
            }
        }
        if (nodeRegistry != null) {
            try {
                nodeRegistry.resign().toCompletableFuture().get(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Could not remove node heartbeat: {}", e.toString());
            }
        }
        if (redisConnection != null) {
            redisConnection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 实际监听端口；配置为 0 时由系统分配。 */
    public int mqttPort() {
        return mqttPort;
    }
}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java
package com.aiot.broker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("aiot.broker")
public record BrokerProperties(
    @DefaultValue("") String nodeId,
    @DefaultValue("0.0.0.0") String mqttHost,
    @DefaultValue("8883") int mqttPort,
    @DefaultValue("true") boolean tlsEnabled,
    @DefaultValue("") String tlsCertificate,
    @DefaultValue("") String tlsPrivateKey,
    @DefaultValue("redis://127.0.0.1:6379") String redisUri,
    @DefaultValue("2s") Duration redisTimeout,
    @DefaultValue("127.0.0.1:9092") String kafkaBootstrapServers,
    @DefaultValue("20000") int kafkaMaxInFlight,
    @DefaultValue("500000") int sessionOutboxCapacity,
    @DefaultValue("131072") int maxMqttFrameBytes,
    @DefaultValue("30") int minKeepAliveSeconds,
    @DefaultValue("300") int maxKeepAliveSeconds,
    @DefaultValue("64") int maxInFlightPerSession,
    @DefaultValue("5s") Duration heartbeatInterval,
    @DefaultValue("15s") Duration heartbeatTtl,
    @DefaultValue("2s") Duration syncInterval
) {}
```

创建 `aiot-broker/src/main/resources/application.yml`：

```yaml
# aiot-broker/src/main/resources/application.yml
spring:
  application:
    name: aiot-broker
  main:
    banner-mode: off

aiot:
  broker:
    # 留空时取主机名（K8s 下即 Pod 名）
    node-id: ${AIOT_BROKER_NODE_ID:}
    mqtt-host: 0.0.0.0
    mqtt-port: 8883
    tls-enabled: true
    tls-certificate: ${AIOT_BROKER_TLS_CERT:}
    tls-private-key: ${AIOT_BROKER_TLS_KEY:}
    redis-uri: ${AIOT_REDIS_URI:redis://127.0.0.1:6379}
    kafka-bootstrap-servers: ${AIOT_KAFKA_BOOTSTRAP:127.0.0.1:9092}
```

创建 `aiot-broker/src/main/resources/logback-spring.xml`：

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

- [ ] **Step 4: 运行同一测试集，确认绿灯**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerApplicationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 3, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 核对暂存范围并提交**

```bash
git add -- aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java \
  aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java \
  aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java \
  aiot-broker/src/main/resources/application.yml \
  aiot-broker/src/main/resources/logback-spring.xml \
  aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
git diff --cached --check
git commit -m "feat: 启动、停机与真实依赖联调"
```

---

### Task 13: 运行手册与阶段验收

**Files:**
- Create: `docs/ops/broker-runbook.md`

**Interfaces:**
- Consumes: 已有运行配置及 Task 12 的端到端测试。
- Produces: `docs/ops/broker-runbook.md`。

完整回归与故障验证分开。单节点容器不能证明生产三副本容灾，也不能代替真实压测。

- [ ] **Step 1: 创建运行手册**

创建 `docs/ops/broker-runbook.md`：

````markdown
# aiot-broker 运行手册：接入与上行

适用于完成「Broker 接入与上行」计划后的 `aiot-broker`。下行投递、跨节点踢线、自保护阈值与发布排空尚未实现，上线前不得把它当作完整的生产 Broker。

## 1. 启动前提

| 依赖 | 要求 |
| --- | --- |
| Redis / Valkey | 主从加自动故障切换（如 Sentinel）。**不使用 Redis Cluster**：建连脚本会修改上一个持有节点的会话集合，该键无法与会话键落在同一槽位。 |
| Kafka | 生产集群至少 3 个 Kafka Broker，预先创建 `aiot.ingress.control.v1`、`aiot.ingress.telemetry.v1`、`aiot.ingress.history.v1`，关闭自动建 Topic。每分区 3 副本，跨独立故障域，`min.insync.replicas=2`、`unclean.leader.election.enable=false`。 |
| TLS | PEM 格式的服务端证书链与 PKCS#8 私钥，证书 SAN 覆盖 Bootstrap 下发的入口域名。 |
| JWT 公钥 | 启动前 Redis 中至少有一把公钥（见第 4 节），否则进程拒绝启动。 |
| 负载均衡 | 四层透传，TLS 在 Broker 终止。会话事件里的对端地址取自 TCP 连接，负载均衡不保留源地址时记录到的是负载均衡地址；本版不解析 PROXY protocol。 |

上线前用 Kafka Admin 或运维工具核对每个分区的副本分布、ISR 和 Topic 生效配置。保留 24 小时：`cleanup.policy=delete`、`retention.ms=86400000`、`retention.bytes=-1`。这些是集群和 Topic 的配置，不由 MQTT Broker 的生产者设置。按日志段清理需留磁盘余量；监控最老未消费记录年龄，确保中断恢复和积压追赶在保留窗口内完成。

## 2. 配置项

配置前缀 `aiot.broker`。每一项都可以按 Spring Boot 的规则用环境变量覆盖（去掉连字符并大写，如 `mqtt-port` 对应 `AIOT_BROKER_MQTTPORT`）；下表「环境变量」列是 `application.yml` 里额外约定的名字。

| 配置项 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `node-id` | `AIOT_BROKER_NODE_ID` | 主机名 | 节点标识，不得含 `:`。K8s 下即 Pod 名。 |
| `mqtt-host` | | `0.0.0.0` | 监听地址。 |
| `mqtt-port` | | `8883` | 监听端口。 |
| `tls-enabled` | | `true` | 关闭后以明文监听并打印告警，只用于测试或可信 TLS 终结器之后。 |
| `tls-certificate` | `AIOT_BROKER_TLS_CERT` | 空 | 证书链文件路径。TLS 开启而此项为空时启动失败。 |
| `tls-private-key` | `AIOT_BROKER_TLS_KEY` | 空 | 私钥文件路径。 |
| `redis-uri` | `AIOT_REDIS_URI` | `redis://127.0.0.1:6379` | Lettuce URI，Sentinel 用 `redis-sentinel://`。 |
| `redis-timeout` | | `2s` | 单条 Redis 命令超时。超时的建连返回「服务不可用」。 |
| `kafka-bootstrap-servers` | `AIOT_KAFKA_BOOTSTRAP` | `127.0.0.1:9092` | Kafka 地址。 |
| `kafka-max-in-flight` | | `20000` | 全节点等待 Kafka 确认的上行条数上限。超出时 QoS 0 上行被丢弃，QoS 1 上行不确认并断开该连接。 |
| `max-mqtt-frame-bytes` | | `131072` | MQTT 报文长度上限，超出即断开。 |
| `min-keep-alive-seconds` / `max-keep-alive-seconds` | | `30` / `300` | Keep Alive 允许范围，范围外的 `CONNECT` 被拒绝。 |
| `max-in-flight-per-session` | | `64` | 单连接等待 Kafka 确认的 QoS 1 条数上限，超出即断开。 |
| `heartbeat-interval` / `heartbeat-ttl` | | `5s` / `15s` | 节点心跳的刷新间隔与过期时间。 |
| `sync-interval` | | `2s` | 从 Redis 同步 JWT 公钥与吊销名单的间隔，即吊销生效的最大延迟。 |

## 3. Redis 键

| 键 | 类型 | 内容 | 写入方 |
| --- | --- | --- | --- |
| `aiot:session:{scope}:{clientId}` | Hash | `epoch`、`node`、`boot`。断连后只保留 `epoch`。 | Broker |
| `aiot:node:{nodeId}:hb` | String | 值为本次启动的 `bootId`，带过期时间。 | Broker |
| `aiot:node:{nodeId}:{bootId}:sessions` | Set | 该节点本次启动持有的会话键。 | Broker |
| `aiot:nodes` | Set | 成员 `nodeId:bootId`，登记出现过的节点启动实例。 | Broker |
| `aiot:jwt:keys` | Hash | `kid` → Base64 编码的 X.509 SubjectPublicKeyInfo（P-256）。 | 运维 / Bootstrap |
| `aiot:jwt:revoked` | Sorted Set | 成员 `e:{endpointId}` 或 `j:{jti}`，分值为失效时间的 UTC 毫秒。 | 平台 |

判断终端是否在线：会话 Hash 有 `node` 与 `boot`，且 `aiot:node:{node}:hb` 的值等于 `boot`。

`epoch` 取「上一代次加一」与 Redis 服务器毫秒时间的较大者，由建连脚本原子写入。故障切换丢失最近写入时代次也不会回退。

## 4. 公钥与吊销

发布或轮换公钥（`kid` 与 Bootstrap 签发时写入 JWT 头的一致）：

```bash
openssl pkey -in bootstrap-es256.pem -pubout -outform DER | base64 -w0 > pub.b64
redis-cli HSET aiot:jwt:keys k2026-12 "$(cat pub.b64)"
```

轮换顺序：先发布新公钥，等待一个 `sync-interval`，Bootstrap 再切换签发私钥；旧公钥在旧 JWT 全部过期后用 `HDEL` 删除。Hash 被清空时 Broker 保留内存中已有的公钥。

吊销（分值填该凭据最晚的过期时间，过期后可删除）：

```bash
redis-cli ZADD aiot:jwt:revoked 1798000000000 e:tbox-017
redis-cli ZREMRANGEBYSCORE aiot:jwt:revoked -inf "$(date +%s%3N)"
```

吊销只阻止重新建连。踢掉已在线的连接需要 `ForceDisconnect`，在「下行与集群治理」计划中实现。

## 5. Kafka 记录

记录键为 `scope:endpointId`，只保证同一 Topic 内同一分区的日志顺序，不保证跨 Topic 有序。

| 记录头 `kind` | Topic | 记录值 | 其他记录头 |
| --- | --- | --- | --- |
| `uplink` | 按上行 Topic 的类型段分级：`reply` → control，`history` → history，其余 → telemetry | MQTT 载荷原始字节 | `eventId`（16 字节 UUIDv7）、`mqttTopic`、`epoch`、`rxSeq`、`qos` |
| `session` | `aiot.ingress.control.v1` | `aiot.contract.v1.SessionEvent`（Protobuf） | `eventId` |

## 6. 拒绝与断开

| `CONNACK` 返回码 | 触发条件 | 终端应对 |
| --- | --- | --- |
| `0x02` 标识符被拒 | Client ID 为空，或 Keep Alive 超出允许范围 | 修正参数 |
| `0x03` 服务不可用 | 会话目录（Redis）不可用或超时 | 退避后重连 |
| `0x04` 用户名或密码错误 | 未携带 JWT、JWT 无法解析、算法或签名不对、已过期 | 重新向 Bootstrap 换票 |
| `0x05` 未授权 | 凭据已吊销，或 Client ID 与 JWT 的 `sub` 不一致 | 重新向 Bootstrap 换票 |
| `0x01` 协议版本不可接受（MQTT 5 客户端收到 `0x84`） | 协议版本不是 3.1.1 | 改用 MQTT 3.1.1 |

被拒绝的建连不产生会话事件。已建立的连接断开时，下线事件携带原因码：`NORMAL_DISCONNECT`、`KEEPALIVE_TIMEOUT`（读空闲超过 1.5 倍 Keep Alive）、`SUPERSEDED`（被同一终端的新连接抢占）、`PROTOCOL_ERROR`（QoS 2、重复 `CONNECT`、超长报文，或单连接未确认的 QoS 1 超过上限）、`NOT_AUTHORIZED`（发布到自己命名空间之外）、`PERSIST_FAILED`（Kafka 首写失败或超时）、`CONNECTION_LOST`、`BROKER_SHUTDOWN`。`FORCED`、`DRAINING`、`NODE_FAILED` 留给后续计划。

## 7. Linux、JVM 与 Netty 基线

- 文件句柄：systemd `LimitNOFILE=1048576`，内核 `fs.file-max >= 2097152`。
- 建连队列与端口：`net.core.somaxconn=65535`、`net.ipv4.tcp_max_syn_backlog=65535`、`net.ipv4.ip_local_port_range="10240 65535"`。
- TCP 缓冲：单连接收发缓冲起步 32 KiB，配合内核自适应，不盲目放大。
- 软中断：启用网卡多队列与 RPS，避免软中断集中在一个核。
- `CLOSE_WAIT`：把 `ss -ant state close-wait | wc -l` 与进程 fd 数纳入告警，激增时排查 EventLoop 阻塞或漏关连接。
- GC：默认分代 ZGC（`-XX:+UseZGC`），压测时与 G1 对比心跳集中到达期与重连期的停顿。
- 本地库：启动参数加 `--enable-native-access=ALL-UNNAMED`，Netty 加载 Epoll 本地库时不再告警。
- 堆外内存：显式设置 `-XX:MaxDirectMemorySize`，与堆内存分开预算。
- 泄漏检测：测试使用 `-Dio.netty.leakDetection.level=PARANOID`，预发压测用 `SIMPLE` 或 `ADVANCED`，生产保持默认。
- 日志：`AsyncAppender` 保持 `neverBlock=true`，队列满时丢日志而不阻塞网络线程。

## 8. 停机顺序

收到 `SIGTERM` 后依次：停止定时任务 → 停止接受新连接 → 终止会话（每个会话写出原因为 `BROKER_SHUTDOWN` 的下线事件并从目录注销）→ 关闭存量连接 → 刷出并关闭 Kafka 生产者 → 删除节点心跳 → 关闭 Redis 连接。进程被强杀时没有下线事件，由平台在节点心跳过期后补发。

## 9. 冒烟验证

用独立的标准客户端（`mosquitto-clients`）验证一个新部署的节点。`$JWT` 是 Bootstrap 为 `tbox-017` 签发的令牌，Client ID 必须与其 `sub` 相同。

```bash
C="--cafile ca.crt -h mqtt.example.com -p 8883 -V mqttv311 -i tbox-017 -u tbox-017 -k 60"
# QoS 1 上行：收到 PUBACK 后退出码为 0，记录出现在 aiot.ingress.telemetry.v1
mosquitto_pub $C -P "$JWT" -q 1 -t aiot/v1/prod/tbox-017/up/telemetry -m frame-1
# 校时：回复 24 字节，前 8 字节原样返回
mosquitto_rr $C -P "$JWT" -q 0 -t aiot/v1/prod/tbox-017/up/time -e aiot/v1/prod/tbox-017/down/time -m 12345678 -N | od -An -tx1
# 越权 Topic：连接被断开
mosquitto_pub $C -P "$JWT" -q 1 -t aiot/v1/prod/tbox-018/up/telemetry -m x
# 目录：建连期间有 node 与 boot，断开后只剩 epoch
redis-cli HGETALL aiot:session:prod:tbox-017
```

## 10. 门槛 2 验证记录

| 验证项 | 方法 | 通过标准 |
| --- | --- | --- |
| 依赖兼容 | `mvn test`（Java 25、Spring Boot、Netty、Pekko Typed、Kafka 客户端、Lettuce 同一进程） | 全部通过，输出中没有 `LEAK` |
| 端到端链路 | `BrokerApplicationTest`（真实 Valkey 与 Kafka 容器） | 上行与上下线事件落入对应 Topic，目录随建连与断连变化 |
| 本地校时延迟 | 标准 MQTT 客户端向 `.../up/time` 发 QoS 0，统计往返时间 | 回复 24 字节，不写 Kafka；记录云内 P99 |
| 单机连接内存 | 压测客户端建立 10 万空闲连接 | 记录单连接堆内与堆外内存均值，断连后 `CLOSE_WAIT` 归零 |
| 重连风暴下的目录写入延迟 | 10 万连接同时断开重连，统计建连脚本耗时 | 记录 P99，并确认超过 `redis-timeout` 的建连收到 `0x03` |
| 历史积压下的回执通道 | 向 history 注入积压的同时发 `reply` 上行 | control Topic 的写入延迟不受 history 积压影响 |

压缩炸弹拦截属于平台侧解码，在 `aiot-platform` 的计划中验证。
````

- [ ] **Step 2: 在根目录回归全部模块并检查日志**

Run: `mvn test`

Expected: PASS，公共模块 12 个、契约模块 1 个、Broker 模块 92 个；无失败、跳过或 `LEAK:`，构建结果 `BUILD SUCCESS`。

- [ ] **Step 3: 核对暂存范围并提交**

```bash
git add -- docs/ops/broker-runbook.md
git diff --cached --check
git commit -m "docs: 运行手册与阶段验收"
```

## 完成标准与交接

- [ ] 以上各组测试及全量回归通过，保留 Java、依赖版本、测试摘要和未执行的环境项。故障注入时允许出现预期的失败日志，不允许提前确认或泄漏。
- [ ] 按手册验证 TLS、拒连、目录清理和一条 QoS 1 完整链路。核对 P0 回执与普通上行的隔离、超时和事件补投。以合成数据进行跨连接 P2 拥塞与单连接 ACK 缺口两种测试。
- [ ] 在压测环境记录计划 1 的容量证据，评审不满足项；未通过前不能给出生产容量承诺。三节点 ISR 和跨节点恢复不是本计划单容器测试的结论。
- [ ] 将契约版本、拒连语义、连接归属、投递边界和容量记录交给计划 2 与 3。计划 4 以这些接入记录验证版本重放和跨 Topic 乱序。
