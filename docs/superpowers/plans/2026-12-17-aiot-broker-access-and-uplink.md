# AIoT 实施计划 1：`aiot-broker` 接入与上行

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付一个可运行的 `aiot-broker`：终端携带 Bootstrap 签发的 JWT 通过 MQTT 3.1.1 over TLS 建连，上行原帧分级首写 Kafka 并按序确认，连接的上下线写成会话事件，会话归属登记在 Redis 会话目录。

**Architecture:** 对应[架构设计 V1.2](../specs/2026-12-17-aiot-architecture-design.md) 的 `aiot-broker` 部署单元，覆盖第 5 节（上行可靠性、分级与校时）、第 7.2 节（会话目录与节点心跳）、第 7.3 节第 4、5 条（同节点抢占、连接内会话）与第 7.4 节第 5、6 条（本地验签、吊销名单）。Netty 负责 TLS、MQTT 编解码与入站校验，把不可变的字节载荷交给每连接一个的 Pekko Typed `SessionActor`；Actor 经有界发送通道写入对应优先级的 Kafka Topic，确认前缀连续后才回 `PUBACK`。Broker 只依赖 Kafka 与 Redis，不连接 PostgreSQL。本计划是[实施路线图](2026-12-17-aiot-implementation-roadmap.md)六份计划中的第一份。

**Tech Stack:** Java 25 LTS、Maven 3.9+、Spring Boot `4.0.10`、Netty `4.2.22.Final`、Apache Pekko Typed `2.0.0`（Scala 2.13）、Kafka 客户端 `4.4.0`、Lettuce `6.8.2.RELEASE`（由 Spring Boot 管理）、`nimbus-jose-jwt` `10.11.1`、Protobuf `4.37.0`、`uuid-creator` `6.1.1`、JUnit 5、Testcontainers `2.0.5`（由 Spring Boot 管理）。

## Global Constraints

- 纯 Java 25 技术栈。Apache Pekko Typed 只用在 Broker 会话，不叠加 Cluster Sharding、Remoting 或 Pekko Persistence。
- 首版只支持 MQTT 3.1.1。未实现的特性（MQTT 5、QoS 2、遗嘱、保留消息）必须拒绝或断开，不静默降级。
- 会话只活在连接内：`Session Present` 恒为 0，`CONNECT` 的 Clean Session 标志不影响行为，下行主题隐式订阅，`SUBSCRIBE` 只校验范围并回 `SUBACK`。
- JWT 放在 `CONNECT` 的 `Password` 字段，统一 ES256，Broker 在内存中按 `kid` 保留多版本公钥，验签不访问任何存储。`CONNECT` 阶段拒收过期 JWT，存量连接不按 `exp` 踢断。
- **Broker 不连接 PostgreSQL，建连路径上没有数据库事务。**
- 会话目录只在建连和断连时写，禁止逐连接续期；心跳按节点而不是按连接。Redis 不可用时保持存量连接和上行，拒绝新建连。
- `epoch` 由 Redis 会话目录脚本原子分配，单设备严格递增；不得用 Broker 本机时间戳或随机数替代。所有跨异步边界的回调都要比对 `epoch`，不符即丢弃。
- 上行分级在写入 Kafka 之前完成，只按授权 Topic 分流：`aiot.ingress.control.v1`、`aiot.ingress.telemetry.v1`、`aiot.ingress.history.v1`。Kafka Key 为规范化的「环境、租户、终端」。
- 对 QoS 1，只有 Kafka 明确成功、前序无确认缺口、原连接代次仍有效时才发送 `PUBACK`。`send()` 返回、内存排队或 `ActorRef.tell()` 都不代表写入成功。
- MQTT 四时间戳校时走 QoS 0，由 Broker 本地直回，不写 Kafka。校时报文是所有产品相同的定长帧，不随产品的载荷格式变化。
- Broker 不解析业务载荷：T-Box 的厂商十六进制帧（首款型号在线路上是 HEX 文本）与其余终端的 Protobuf 报文都按不透明字节处理，原样写入 Kafka，格式差异由计划 4 的协议插件处理。
- Netty EventLoop 与 Actor 内禁止阻塞：不做同步 Kafka、Redis 调用，不做业务解码，日志队列满时丢弃而不是阻塞。
- 跨异步边界前把载荷复制为独占 `byte[]` 并释放引用计数对象。测试固定开启 `-Dio.netty.leakDetection.level=PARANOID`，输出中不得出现 `LEAK`。
- 全局消息 ID 使用本地生成的 UUIDv7；`rxSeq` 只在单连接内有效，由 `SessionActor` 本地递增。
- 被拒绝的建连不产生会话事件，只记 Broker 日志。

## 前置条件

- OpenJDK 25 与 Maven 3.9+。
- 本机可用的 Docker：Task 6、7、11 的测试用 Testcontainers 启动 `valkey/valkey:8-alpine` 与 `apache/kafka-native:4.1.0`。
- 所有命令在仓库根目录执行。

## 本计划做出的设计取舍

规格没有细化、由本计划定下的实现细节，后续计划以此为准。其中 `epoch` 的取值与 Redis 部署形态已同步写回规格第 4.3 节与第 7.2 节。

| 取舍 | 做法 | 原因 |
| --- | --- | --- |
| `epoch` 的取值 | 建连脚本内取「上一代次 + 1」与 Redis 服务器毫秒时间的较大者 | 纯计数在故障切换丢失最近写入后会把发出过的代次再发一遍，连接记录按 `(endpointId, epoch)` 合并时会串行 |
| Redis 部署形态 | 主从加自动故障切换，不使用 Redis Cluster | 建连脚本要修改上一个持有节点的会话集合，该键无法与会话键同槽 |
| Client ID | 必须等于 JWT 的 `sub`（`endpointId`） | 一台终端同一时刻只有一个会话键，抢占语义才成立 |
| Topic 命名空间 | 上行 `aiot/v1/{scope}/{endpointId}/up/{type}[/...]`，下行 `aiot/v1/{scope}/{endpointId}/down/...`，权限由 JWT 身份推出 | 产品模板驱动的遗留 Topic 映射要等门槛 1 的实机样本，在计划 4 中处理 |
| 分级规则 | `type` 段为 `reply` 进 control，`history` 进 history，其余进 telemetry | 零解码开销；不按 Topic 后缀猜测 |
| Kafka 记录 | 记录头 `kind` 区分 `uplink`（值为原始载荷）与 `session`（值为 `SessionEvent`） | 上行不做任何封装，平台按记录头分流 |
| 会话事件与在途预算 | 会话事件不占上行在途预算 | 积压时也不能丢下线事件 |
| QoS 0 首写失败 | 丢弃，只记调试日志，不断开连接 | QoS 0 本身不承诺送达 |

## 本计划不包含

以下内容在[路线图](2026-12-17-aiot-implementation-roadmap.md)的后续计划中：

- 下行投递（gRPC `DeliverDownlink`）、在途结果回流、Packet ID 分配。
- 跨节点抢占与 `ForceDisconnect`。本计划只处理同节点抢占；旧连接在其他节点时会残留到读空闲超时，期间其上行仍可写入 Kafka，目录只指向新连接。
- 四个自保护阈值与就绪探针、`preStop` 限速排空、Redis 故障切换后的目录重建、指标导出。
- 按产品模板配置的帧长上限与 Keep Alive 范围。本计划用节点级的统一配置，产品模板快照在计划 4 发布到 Redis 后再接入。
- `aiot-bootstrap`（mTLS 换票）与 `aiot-platform`（解码、有界解压、下行重试、七项首版能力）。

## 文件清单

```text
.gitignore                                                                          # 忽略构建输出
pom.xml                                                                             # 根聚合 POM，锁定版本矩阵
aiot-common/pom.xml
aiot-contract/pom.xml                                                               # Protobuf 代码生成
aiot-broker/pom.xml
aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto                   # 会话事件契约
aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java
aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java                       # 本地 UUIDv7
aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java                # 三级上行 Topic
aiot-common/src/main/java/com/aiot/common/model/SessionKey.java                     # 隔离域 + Client ID
aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java                  # Kafka 分区键
aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java                # 不可变上行原帧事件
aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java
aiot-common/src/test/java/com/aiot/common/model/ModelTest.java
aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java                    # 设备 JWT 声明
aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java           # 验签失败原因
aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java                          # P-256 密钥的 Base64 DER 编解码
aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java                 # ES256 签发
aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java               # 按 kid 本地验签
aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java
aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java       # 首写前按 Topic 分级
aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java            # 按 rxSeq 有序放行 PUBACK
aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java
aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java
aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java             # 上行首写抽象
aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java        # 会话事件写出抽象
aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java        # 幂等生产者、在途预算
aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java
aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java                 # nodeId + bootId
aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java                  # Redis 键约定
aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java           # 会话目录抽象
aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java      # Lua 原子注册与注销
aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java                 # 节点级心跳
aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java              # 吊销判断抽象
aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java              # 吊销名单内存快照
aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java              # JWT 公钥同步
aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java
aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java               # 已鉴权连接的身份与代次
aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java              # 会话 Actor 的依赖
aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java                 # 连接内会话状态机
aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java            # 会话路由与同节点抢占
aiot-broker/src/main/resources/application.conf                                     # Pekko 调度与关闭钩子
aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java               # 会话与接入测试共用的替身
aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java
aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java                   # 按身份限定的 Topic 权限
aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java        # 本地 QoS 0 校时
aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java
aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java
aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java             # 网络参数与协议上限
aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java         # 连接 Handler 的依赖
aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java      # CONNECT 验签、注册、报文分发
aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java           # Netty 启动器（Epoll/NIO、TLS）
aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java             # 基于 Netty 编解码器的测试客户端
aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java
aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java              # 外部配置
aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java                    # 启动类
aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java                        # 装配、定时同步与有序停机
aiot-broker/src/main/resources/application.yml                                      # 默认配置
aiot-broker/src/main/resources/logback-spring.xml                                   # 不阻塞的异步日志
aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
docs/ops/broker-runbook.md                                                          # 运行手册
```

---

### Task 1: Maven 骨架、版本矩阵与会话事件契约

**Files:**
- Create: `.gitignore`
- Create: `pom.xml`
- Create: `aiot-common/pom.xml`
- Create: `aiot-contract/pom.xml`
- Create: `aiot-broker/pom.xml`
- Create: `aiot-contract/src/main/proto/aiot/contract/v1/session_event.proto`
- Test: `aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java`

**Interfaces:**
- Consumes: 无。
- Produces:
  - 三模块 Maven 工程：`aiot-common`（标识、模型、JWT）、`aiot-contract`（跨进程 Protobuf 契约）、`aiot-broker`（可执行的 Spring Boot 应用）。
  - 根 POM 锁定的版本：Spring Boot `4.0.10`、Netty `4.2.22.Final`、Pekko `2.0.0`、Kafka 客户端 `4.4.0`、`uuid-creator` `6.1.1`、`nimbus-jose-jwt` `10.11.1`、Protobuf `4.37.0`。
  - 生成的 Java 类型 `com.aiot.contract.v1.SessionEvent`、`SessionEventType`（`ONLINE`、`OFFLINE`）、`DisconnectReason`（`NORMAL_DISCONNECT`、`KEEPALIVE_TIMEOUT`、`SUPERSEDED`、`FORCED`、`DRAINING`、`PROTOCOL_ERROR`、`NOT_AUTHORIZED`、`PERSIST_FAILED`、`CONNECTION_LOST`、`BROKER_SHUTDOWN`、`NODE_FAILED`）。

会话事件是 Broker 写给平台的第一份跨进程契约，放在独立模块里，后续 `aiot-platform` 直接依赖同一份 `.proto`。测试把字段号和枚举值钉死，防止以后有人改号。

- [ ] **Step 1: 创建构建文件**

`netty.version` 与 `kafka.version` 是 Spring Boot BOM 的同名属性，在根 POM 里覆盖即可统一版本。`aiot-broker` 此时还没有主类，只运行 `mvn test`，不要运行 `mvn package`。

创建 `.gitignore`：

```gitignore
target/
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

- [ ] **Step 2: 写失败的契约测试**

创建 `aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java`：

```java
// aiot-contract/src/test/java/com/aiot/contract/v1/SessionEventContractTest.java
package com.aiot.contract.v1;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SessionEventContractTest {

    @Test
    void keepsPublishedFieldNumbersAndEnumValuesStable() throws Exception {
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

- [ ] **Step 3: 运行测试，确认失败**

Run: `mvn -pl aiot-contract -am test`

Expected: FAIL，`protobuf-maven-plugin` 报 `NO SOURCES`：还没有任何 `.proto` 文件。

- [ ] **Step 4: 定义会话事件**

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
  string tenant_id = 4;
  string endpoint_id = 5;
  int64 epoch = 6;               // 连接代次，平台按 (endpoint_id, epoch) 合并上线与下线
  string node_id = 7;
  string boot_id = 8;
  int64 occurred_at_ms = 9;      // UTC 毫秒
  string remote_address = 10;    // 仅 ONLINE 携带
  int32 keep_alive_seconds = 11; // 仅 ONLINE 携带
  DisconnectReason reason = 12;  // 仅 OFFLINE 携带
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

- [ ] **Step 5: 运行测试，确认通过**

Run: `mvn -pl aiot-contract -am test`

Expected: PASS，`SessionEventContractTest` 输出 `Tests run: 1, Failures: 0, Errors: 0`。

- [ ] **Step 6: 提交**

```bash
git add .gitignore pom.xml aiot-common/pom.xml aiot-contract aiot-broker/pom.xml
git commit -m "build: 建立 Maven 多模块骨架、版本矩阵与会话事件契约"
```

---

### Task 2: `aiot-common`：UUIDv7 标识与接入模型

**Files:**
- Create: `aiot-common/src/main/java/com/aiot/common/id/IdGenerator.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/IngressPriority.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/SessionKey.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java`
- Create: `aiot-common/src/main/java/com/aiot/common/model/RawIngressEvent.java`
- Test: `aiot-common/src/test/java/com/aiot/common/id/IdGeneratorTest.java`
- Test: `aiot-common/src/test/java/com/aiot/common/model/ModelTest.java`

**Interfaces:**
- Consumes: Task 1 的 `aiot-common/pom.xml`（已声明 `uuid-creator`）。
- Produces:
  - `IdGenerator.nextUuidV7(): UUID`、`IdGenerator.toBytes(UUID): byte[]`（16 字节）、`IdGenerator.fromBytes(byte[]): UUID`。
  - `enum IngressPriority { CONTROL, TELEMETRY, HISTORY }`，`topicName()` 依次返回 `aiot.ingress.control.v1`、`aiot.ingress.telemetry.v1`、`aiot.ingress.history.v1`。
  - `record SessionKey(String scope, String clientId)`，`canonicalKey()` 返回 `scope:clientId`。
  - `PartitionKeys.of(String scope, String tenantId, String endpointId): String`，返回 `scope:tenantId:endpointId`。
  - `record RawIngressEvent(UUID eventId, String scope, String tenantId, String endpointId, long epoch, long rxSeq, IngressPriority priority, String mqttTopic, int qos, boolean dup, Integer packetId, Instant receivedAtUtc, byte[] payload)`，`partitionKey()` 委托 `PartitionKeys.of`。

全局标识统一用本地生成的 UUIDv7。Kafka 分区键固定为「环境、租户、终端」，同一终端的上行与会话事件因此落在同一分区。

- [ ] **Step 1: 写失败的测试**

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

        assertEquals("prod:tenant-a:tbox-017", first.partitionKey());
        assertEquals(first.partitionKey(), second.partitionKey());
    }

    @Test
    void prioritiesMapToTieredIngressTopics() {
        assertEquals("aiot.ingress.control.v1", IngressPriority.CONTROL.topicName());
        assertEquals("aiot.ingress.telemetry.v1", IngressPriority.TELEMETRY.topicName());
        assertEquals("aiot.ingress.history.v1", IngressPriority.HISTORY.topicName());
    }

    private static RawIngressEvent event(UUID eventId, long rxSeq) {
        return new RawIngressEvent(
            eventId, "prod", "tenant-a", "tbox-017", 7L, rxSeq, IngressPriority.TELEMETRY,
            "aiot/v1/prod/tbox-017/up/telemetry", 1, false, (int) rxSeq, Instant.now(), new byte[]{1}
        );
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-common test -Dtest='IdGeneratorTest,ModelTest'`

Expected: FAIL，编译错误：`IdGenerator`、`SessionKey` 等类型不存在。

- [ ] **Step 3: 实现标识与模型**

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

创建 `aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java`：

```java
// aiot-common/src/main/java/com/aiot/common/model/PartitionKeys.java
package com.aiot.common.model;

public final class PartitionKeys {

    private PartitionKeys() {}

    /** 同一终端的上行与会话事件必须落在同一分区，Key 只能由认证身份构成，不能含随机事件号。 */
    public static String of(String scope, String tenantId, String endpointId) {
        return scope + ":" + tenantId + ":" + endpointId;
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
    String tenantId,
    String endpointId,
    long epoch,
    long rxSeq,
    IngressPriority priority,
    String mqttTopic,
    int qos,
    boolean dup,
    Integer packetId,
    Instant receivedAtUtc,
    byte[] payload
) {
    public String partitionKey() {
        return PartitionKeys.of(scope, tenantId, endpointId);
    }
}
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-common test -Dtest='IdGeneratorTest,ModelTest'`

Expected: PASS，`Tests run: 4, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-common/src
git commit -m "feat(common): UUIDv7 标识、会话键与上行接入事件模型"
```

---

### Task 3: `aiot-common`：设备 JWT 的签发与验签

**Files:**
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceClaims.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/InvalidTokenException.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/EcKeys.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtIssuer.java`
- Create: `aiot-common/src/main/java/com/aiot/common/auth/DeviceJwtVerifier.java`
- Test: `aiot-common/src/test/java/com/aiot/common/auth/DeviceJwtTest.java`

**Interfaces:**
- Consumes: Task 1 的 `aiot-common/pom.xml`（已声明 `nimbus-jose-jwt`）。
- Produces:
  - `record DeviceClaims(String endpointId, String scope, String tenantId, String productRevision, long aclVersion, String jti, Instant expiresAt)`。`endpointId` 对应 JWT 的 `sub`。
  - `DeviceJwtIssuer(String kid, ECPrivateKey privateKey)`，`issue(DeviceClaims): String`。Broker 的测试和后续的 `aiot-bootstrap` 用它签发。
  - `DeviceJwtVerifier`：`replaceKeys(Map<String, ECPublicKey> publicKeysByKid)`、`keyCount(): int`、`verify(String token, Instant now): DeviceClaims throws InvalidTokenException`。线程安全，验签不访问任何存储。
  - `InvalidTokenException.reason()`，取值 `MALFORMED`、`UNSUPPORTED_ALGORITHM`、`UNKNOWN_KEY`、`BAD_SIGNATURE`、`EXPIRED`、`MISSING_CLAIM`。
  - `EcKeys.publicKeyFromBase64(String): ECPublicKey`、`EcKeys.privateKeyFromBase64(String): ECPrivateKey`、`EcKeys.toBase64(Key): String`。公钥为 X.509 SubjectPublicKeyInfo，私钥为 PKCS#8。

只接受 ES256。验签器先核对算法再按 `kid` 选公钥，`alg=none` 和用公钥字节冒充 HS256 密钥的令牌在选密钥之前就被拒绝。过期判断用调用方传入的云端时间，不读终端时钟。

- [ ] **Step 1: 写失败的测试**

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
        return new DeviceClaims("tbox-017", "prod", "tenant-a", "tbox-m1-r3", 5L, "jti-0001", expiresAt);
    }

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-common test -Dtest=DeviceJwtTest`

Expected: FAIL，编译错误：`DeviceJwtIssuer`、`DeviceJwtVerifier` 等类型不存在。

- [ ] **Step 3: 实现签发与验签**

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
    String tenantId,
    String productRevision,
    long aclVersion,
    String jti,
    Instant expiresAt
) {
    public DeviceClaims {
        Objects.requireNonNull(endpointId, "endpointId");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(productRevision, "productRevision");
        Objects.requireNonNull(jti, "jti");
        Objects.requireNonNull(expiresAt, "expiresAt");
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
            .claim("tenantId", claims.tenantId())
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
            String tenantId = body.getStringClaim("tenantId");
            String productRevision = body.getStringClaim("productRevision");
            Long aclVersion = body.getLongClaim("aclVersion");
            String jti = body.getJWTID();
            if (isBlank(endpointId) || isBlank(scope) || isBlank(tenantId)
                || isBlank(productRevision) || aclVersion == null || isBlank(jti)) {
                throw new InvalidTokenException(Reason.MISSING_CLAIM);
            }
            return new DeviceClaims(
                endpointId, scope, tenantId, productRevision, aclVersion, jti, body.getExpirationTime().toInstant()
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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-common test -Dtest=DeviceJwtTest`

Expected: PASS，`Tests run: 8, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-common/src
git commit -m "feat(common): ES256 设备 JWT 的签发与本地验签"
```

---

### Task 4: 上行分级与有序 `PUBACK` 屏障

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressTopicClassifier.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/OrderedAckTracker.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/IngressTopicClassifierTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/OrderedAckTrackerTest.java`

**Interfaces:**
- Consumes: `IngressPriority`（Task 2）。
- Produces:
  - `IngressTopicClassifier.classify(String mqttTopic): IngressPriority`。按 `aiot/v1/{scope}/{endpointId}/up/{type}[/...]` 的 `type` 段分级：`reply` 为 `CONTROL`，`history` 为 `HISTORY`，其余为 `TELEMETRY`。
  - `OrderedAckTracker(int maxInFlight)`：`register(int packetId): long`（返回从 1 开始的 `rxSeq`，窗口已满时抛 `IllegalStateException`）、`markPersisted(long rxSeq): List<Integer>`（返回此刻可以按序确认的 Packet ID）、`inFlightCount(): int`。只在单个 Actor 内使用，不加锁。

两个都是不依赖外部系统的纯逻辑。分级只看 Topic，不解码载荷；确认屏障保证后写成功的消息不会越过先收到的消息先回 `PUBACK`。

- [ ] **Step 1: 写失败的测试**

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

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='IngressTopicClassifierTest,OrderedAckTrackerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`IngressTopicClassifier`、`OrderedAckTracker` 不存在。

- [ ] **Step 3: 实现分级器与确认屏障**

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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='IngressTopicClassifierTest,OrderedAckTrackerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): 上行按 Topic 分级与按 rxSeq 有序放行 PUBACK"
```

---

### Task 5: Kafka 首写发布器

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/IngressPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java`

**Interfaces:**
- Consumes: `RawIngressEvent`、`IngressPriority`、`PartitionKeys`、`IdGenerator`（Task 2）；`SessionEvent`（Task 1）。
- Produces:
  - `interface IngressPublisher`：`CompletableFuture<PublishReceipt> publish(RawIngressEvent event)`，`record PublishReceipt(String topic, int partition, long offset)`。Future 成功才代表 Kafka 已明确写入。
  - `interface SessionEventPublisher`：`CompletableFuture<Void> publish(SessionEvent event)`。
  - `KafkaIngressPublisher implements IngressPublisher, SessionEventPublisher, AutoCloseable`：`KafkaIngressPublisher(String bootstrapServers, int maxInFlight)`、`inFlight(): int`、`close()`；常量 `KIND_UPLINK = "uplink"`、`KIND_SESSION = "session"`。
  - Kafka 记录格式：键为 `scope:tenantId:endpointId`；记录头 `kind` 区分上行（值为原始载荷，另带 `eventId`、`mqttTopic`、`epoch`、`rxSeq`、`qos`）与会话事件（值为 `SessionEvent` 的 Protobuf 字节，另带 `eventId`，固定写入 `aiot.ingress.control.v1`）。

生产者固定 `acks=all` 与幂等。`send()` 可能在取元数据时阻塞，所以统一交给一条提交线程，调用方（Actor）永不阻塞，单线程提交也保住了同一终端的顺序。上行受全节点在途条数预算约束，超出立即失败；会话事件每条连接至多两条，不占预算，积压时也不会丢下线事件。

- [ ] **Step 1: 写失败的测试**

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
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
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
        MockProducer<String, byte[]> producer = autoCompletingProducer();
        int total = 2_000;
        try (KafkaIngressPublisher publisher = new KafkaIngressPublisher(producer, total)) {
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
        try (KafkaIngressPublisher publisher = new KafkaIngressPublisher(producer, 4)) {
            publisher.publish(event).get(5, TimeUnit.SECONDS);
        }

        ProducerRecord<String, byte[]> record = producer.history().getFirst();
        assertEquals("aiot.ingress.telemetry.v1", record.topic());
        assertEquals("prod:tenant-a:tbox-01", record.key());
        assertArrayEquals(event.payload(), record.value());
        assertEquals("uplink", headerText(record, "kind"));
        assertEquals(event.eventId(), IdGenerator.fromBytes(record.headers().lastHeader("eventId").value()));
        assertEquals("aiot/v1/prod/tbox-01/up/telemetry", headerText(record, "mqttTopic"));
        assertEquals("17", headerText(record, "epoch"));
    }

    @Test
    void failsFastWithoutSendingWhenInFlightBudgetIsExhausted() throws Exception {
        MockProducer<String, byte[]> producer =
            new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
        try (KafkaIngressPublisher publisher = new KafkaIngressPublisher(producer, 1)) {
            CompletableFuture<IngressPublisher.PublishReceipt> first = publisher.publish(uplink(1L));
            CompletableFuture<IngressPublisher.PublishReceipt> second = publisher.publish(uplink(2L));

            ExecutionException rejected = assertThrows(ExecutionException.class, () -> second.get(1, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, rejected.getCause());
            assertFalse(first.isDone());
            assertEquals(1, publisher.inFlight());
        }
    }

    @Test
    void writesSessionEventsToControlTopicOnTheSamePartitionKeyAsUplink() throws Exception {
        MockProducer<String, byte[]> producer =
            new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
        SessionEvent offline = SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(SessionEventType.OFFLINE)
            .setScope("prod")
            .setTenantId("tenant-a")
            .setEndpointId("tbox-01")
            .setEpoch(17L)
            .setOccurredAtMs(1_797_000_000_000L)
            .setReason(DisconnectReason.KEEPALIVE_TIMEOUT)
            .build();
        // 上行占满在途预算时也必须能写出：会话事件不占上行预算
        try (KafkaIngressPublisher publisher = new KafkaIngressPublisher(producer, 1)) {
            publisher.publish(uplink(1L));
            CompletableFuture<Void> written = publisher.publish(offline);
            awaitHistorySize(producer, 2);
            producer.completeNext();
            producer.completeNext();
            written.get(5, TimeUnit.SECONDS);
        }

        ProducerRecord<String, byte[]> record = producer.history().getLast();
        assertEquals("aiot.ingress.control.v1", record.topic());
        assertEquals("prod:tenant-a:tbox-01", record.key());
        assertEquals("session", headerText(record, "kind"));
        assertEquals(offline, SessionEvent.parseFrom(record.value()));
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
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private static RawIngressEvent uplink(long rxSeq) {
        return new RawIngressEvent(
            IdGenerator.nextUuidV7(),
            "prod",
            "tenant-a",
            "tbox-01",
            17L,
            rxSeq,
            IngressPriority.TELEMETRY,
            "aiot/v1/prod/tbox-01/up/telemetry",
            1,
            false,
            (int) rxSeq,
            Instant.now(),
            new byte[]{0x23, 0x23, (byte) rxSeq}
        );
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`KafkaIngressPublisher` 不存在。

- [ ] **Step 3: 实现发布接口与 Kafka 发布器**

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
import org.apache.kafka.common.header.Header;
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
import java.util.concurrent.TimeUnit;

/**
 * 上行原帧与会话事件的 Kafka 首写。记录头 kind 区分两类记录：uplink 的值是终端原始字节，
 * session 的值是 SessionEvent 的 Protobuf 编码。
 */
public final class KafkaIngressPublisher implements IngressPublisher, SessionEventPublisher, AutoCloseable {

    public static final String KIND_UPLINK = "uplink";
    public static final String KIND_SESSION = "session";

    private final Producer<String, byte[]> producer;
    private final int maxInFlight;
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
        this.maxInFlight = maxInFlight;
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
        if (!inFlightBudget.tryAcquire()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Kafka ingress in-flight budget exhausted"));
        }
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            event.priority().topicName(),
            null,
            event.receivedAtUtc().toEpochMilli(),
            event.partitionKey(),
            event.payload(),
            List.of(
                header("kind", KIND_UPLINK),
                new RecordHeader("eventId", IdGenerator.toBytes(event.eventId())),
                header("mqttTopic", event.mqttTopic()),
                header("epoch", Long.toString(event.epoch())),
                header("rxSeq", Long.toString(event.rxSeq())),
                header("qos", Integer.toString(event.qos()))
            )
        );
        return send(record).whenComplete((receipt, error) -> inFlightBudget.release());
    }

    /** 会话事件每条连接至多两条，不占上行在途预算，避免积压时丢失下线事件。 */
    @Override
    public CompletableFuture<Void> publish(SessionEvent event) {
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
            IngressPriority.CONTROL.topicName(),
            null,
            event.getOccurredAtMs(),
            PartitionKeys.of(event.getScope(), event.getTenantId(), event.getEndpointId()),
            event.toByteArray(),
            List.of(
                header("kind", KIND_SESSION),
                new RecordHeader("eventId", event.getEventId().toByteArray())
            )
        );
        return send(record).thenApply(receipt -> null);
    }

    /** 上行在途条数，供 Broker 自保护阈值读取。 */
    public int inFlight() {
        return maxInFlight - inFlightBudget.availablePermits();
    }

    private CompletableFuture<PublishReceipt> send(ProducerRecord<String, byte[]> record) {
        CompletableFuture<PublishReceipt> promise = new CompletableFuture<>();
        try {
            // producer.send 可能因元数据拉取或 buffer.memory 阻塞，放到独立提交线程避免阻塞 Actor Dispatcher
            submitExecutor.execute(() -> {
                try {
                    producer.send(record, (metadata, error) -> {
                        if (error != null) {
                            promise.completeExceptionally(error);
                        } else {
                            promise.complete(new PublishReceipt(metadata.topic(), metadata.partition(), metadata.offset()));
                        }
                    });
                } catch (Throwable t) {
                    promise.completeExceptionally(t);
                }
            });
        } catch (Throwable rejected) {
            promise.completeExceptionally(rejected);
        }
        return promise;
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        submitExecutor.shutdown();
        try {
            submitExecutor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        producer.close();
    }
}
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): 有界在途的 Kafka 首写发布器，上行与会话事件共用分区键"
```

---

### Task 6: Redis 会话目录

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeIdentity.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java`

**Interfaces:**
- Consumes: `SessionKey`（Task 2）。需要本机 Docker：测试用 Testcontainers 启动 `valkey/valkey:8-alpine`。
- Produces:
  - `record NodeIdentity(String nodeId, String bootId)`，两者非空且不含 `:`。
  - `RedisKeys`：常量 `NODES = "aiot:nodes"`、`JWT_KEYS = "aiot:jwt:keys"`、`JWT_REVOKED = "aiot:jwt:revoked"`；`session(SessionKey): String`（`aiot:session:{scope}:{clientId}`）、`nodeHeartbeat(String nodeId): String`（`aiot:node:{nodeId}:hb`）、`nodeSessions(NodeIdentity): String`（`aiot:node:{nodeId}:{bootId}:sessions`）。
  - `interface SessionDirectory`：`CompletionStage<Registration> register(SessionKey key)`、`CompletionStage<Boolean> unregister(SessionKey key, long epoch)`；`record Registration(long epoch, String previousNodeId, String previousBootId)`，`hadPreviousOwner(): boolean`。
  - `RedisSessionDirectory(RedisAsyncCommands<String, String> redis, NodeIdentity self) implements SessionDirectory`。

目录只在建连和断连时写。建连脚本原子完成四件事：算出新 `epoch`、把目录指向本节点、从旧节点的会话集合里移除、返回旧归属。`epoch` 取「上一代次加一」与 Redis 服务器毫秒时间的较大者：平时严格递增，故障切换丢了最近的写入时也不会把发出过的代次再发一遍。断连脚本比较 `epoch` 后才清除归属，迟到的旧连接注销不会误删新连接。脚本会修改上一个持有节点的集合键，因此 Redis 采用主从加自动故障切换，不使用 Redis Cluster。

- [ ] **Step 1: 写失败的测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java
package com.aiot.broker.directory;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.common.model.SessionKey;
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

import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisSessionDirectoryTest {

    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>("valkey/valkey:8-alpine").withExposedPorts(6379);

    private static final NodeIdentity NODE_A = new NodeIdentity("broker-a", "boot-a1");
    private static final NodeIdentity NODE_B = new NodeIdentity("broker-b", "boot-b1");
    private static final SessionKey KEY = new SessionKey("prod", "tbox-017");

    private static RedisClient client;
    private static StatefulRedisConnection<String, String> connection;
    private static RedisCommands<String, String> redis;

    private SessionDirectory nodeA;
    private SessionDirectory nodeB;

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
        Registration registration = await(nodeA.register(KEY));

        assertFalse(registration.hadPreviousOwner());
        assertTrue(registration.epoch() > 0);
        assertEquals(
            Map.of("epoch", Long.toString(registration.epoch()), "node", "broker-a", "boot", "boot-a1"),
            redis.hgetall("aiot:session:prod:tbox-017")
        );
        assertTrue(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
    }

    @Test
    void takeoverFromAnotherNodeIncreasesEpochAndReturnsPreviousOwner() throws Exception {
        Registration first = await(nodeA.register(KEY));
        Registration second = await(nodeB.register(KEY));

        assertTrue(second.epoch() > first.epoch());
        assertEquals("broker-a", second.previousNodeId());
        assertEquals("boot-a1", second.previousBootId());
        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void epochsOfRapidReconnectsAreStrictlyIncreasing() throws Exception {
        long previous = 0;
        for (int i = 0; i < 200; i++) {
            long epoch = await(nodeA.register(KEY)).epoch();
            assertTrue(epoch > previous, "epoch must strictly increase");
            previous = epoch;
        }
    }

    @Test
    void staleUnregisterFromOldConnectionKeepsNewerRegistration() throws Exception {
        Registration old = await(nodeA.register(KEY));
        Registration current = await(nodeB.register(KEY));

        assertFalse(await(nodeA.unregister(KEY, old.epoch())));

        assertEquals("broker-b", redis.hget("aiot:session:prod:tbox-017", "node"));
        assertEquals(Long.toString(current.epoch()), redis.hget("aiot:session:prod:tbox-017", "epoch"));
        assertTrue(redis.sismember("aiot:node:broker-b:boot-b1:sessions", "prod:tbox-017"));
    }

    @Test
    void matchingUnregisterClearsOwnerButKeepsEpochForTheNextConnection() throws Exception {
        Registration first = await(nodeA.register(KEY));

        assertTrue(await(nodeA.unregister(KEY, first.epoch())));

        assertEquals(Map.of("epoch", Long.toString(first.epoch())), redis.hgetall("aiot:session:prod:tbox-017"));
        assertFalse(redis.sismember("aiot:node:broker-a:boot-a1:sessions", "prod:tbox-017"));
        Registration next = await(nodeA.register(KEY));
        assertFalse(next.hadPreviousOwner());
        assertTrue(next.epoch() > first.epoch());
    }

    @Test
    void epochDoesNotGoBackwardWhenTheDirectoryEntryIsLost() throws Exception {
        Registration beforeLoss = await(nodeA.register(KEY));
        redis.del("aiot:session:prod:tbox-017");
        Thread.sleep(5);

        Registration afterLoss = await(nodeB.register(KEY));

        assertTrue(afterLoss.epoch() > beforeLoss.epoch());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`RedisSessionDirectory`、`NodeIdentity` 等类型不存在。

- [ ] **Step 3: 实现目录**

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

    /** Hash：epoch、node、boot。断连后只保留 epoch。 */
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

创建 `aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java
package com.aiot.broker.directory;

import com.aiot.common.model.SessionKey;

import java.util.concurrent.CompletionStage;

/** 会话目录只在建连和断连时写，不逐连接续期。所有方法不得阻塞调用线程。 */
public interface SessionDirectory {

    /** 原子完成：生成新的连接代次、把目录指向本节点、返回旧归属。 */
    CompletionStage<Registration> register(SessionKey key);

    /** 仅当目录中的代次仍等于 epoch 时清除归属，返回是否清除。 */
    CompletionStage<Boolean> unregister(SessionKey key, long epoch);

    /** previousNodeId 为空串表示建连前目录中没有归属。 */
    record Registration(long epoch, String previousNodeId, String previousBootId) {
        public boolean hadPreviousOwner() {
            return !previousNodeId.isEmpty();
        }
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

import java.util.List;
import java.util.concurrent.CompletionStage;

public final class RedisSessionDirectory implements SessionDirectory {

    // epoch 取「上一代次 + 1」与 Redis 服务器毫秒时间的较大者：正常情况下严格递增；
    // 故障切换丢失最近写入时，以服务器时间为下限，避免把已发出的代次再发一遍。
    // KEYS[1] 会话 Hash，KEYS[2] 本节点会话集合；ARGV[1] nodeId，ARGV[2] bootId，ARGV[3] 会话键
    private static final String REGISTER = """
        local t = redis.call('TIME')
        local nowMs = t[1] * 1000 + math.floor(t[2] / 1000)
        local prevEpoch = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '0')
        local epoch = math.max(prevEpoch + 1, nowMs)
        local prevNode = redis.call('HGET', KEYS[1], 'node')
        local prevBoot = redis.call('HGET', KEYS[1], 'boot')
        if prevNode then
          redis.call('SREM', 'aiot:node:' .. prevNode .. ':' .. prevBoot .. ':sessions', ARGV[3])
        end
        redis.call('HSET', KEYS[1], 'epoch', string.format('%.0f', epoch), 'node', ARGV[1], 'boot', ARGV[2])
        redis.call('SADD', KEYS[2], ARGV[3])
        return {epoch, prevNode or '', prevBoot or ''}
        """;

    // KEYS[1] 会话 Hash，KEYS[2] 本节点会话集合；ARGV[1] epoch，ARGV[2] 会话键
    private static final String UNREGISTER = """
        if redis.call('HGET', KEYS[1], 'epoch') == ARGV[1] then
          redis.call('HDEL', KEYS[1], 'node', 'boot')
          redis.call('SREM', KEYS[2], ARGV[2])
          return 1
        end
        return 0
        """;

    private final RedisAsyncCommands<String, String> redis;
    private final NodeIdentity self;
    private final String nodeSessionsKey;

    public RedisSessionDirectory(RedisAsyncCommands<String, String> redis, NodeIdentity self) {
        this.redis = redis;
        this.self = self;
        this.nodeSessionsKey = RedisKeys.nodeSessions(self);
    }

    @Override
    public CompletionStage<Registration> register(SessionKey key) {
        return redis.<List<Object>>eval(
            REGISTER,
            ScriptOutputType.MULTI,
            new String[]{RedisKeys.session(key), nodeSessionsKey},
            self.nodeId(), self.bootId(), key.canonicalKey()
        ).thenApply(reply -> new Registration((Long) reply.get(0), (String) reply.get(1), (String) reply.get(2)));
    }

    @Override
    public CompletionStage<Boolean> unregister(SessionKey key, long epoch) {
        return redis.<Long>eval(
            UNREGISTER,
            ScriptOutputType.INTEGER,
            new String[]{RedisKeys.session(key), nodeSessionsKey},
            Long.toString(epoch), key.canonicalKey()
        ).thenApply(removed -> removed == 1L);
    }
}
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 6, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): Redis 会话目录，建连脚本原子分配 epoch 并返回旧归属"
```

---

### Task 7: 节点心跳、吊销名单与 JWT 公钥同步

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCheck.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/RevocationCache.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/JwtKeyRefresher.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/cluster/ClusterSyncTest.java`

**Interfaces:**
- Consumes: `NodeIdentity`、`RedisKeys`（Task 6）；`DeviceJwtVerifier`、`EcKeys`（Task 3）。需要本机 Docker。
- Produces:
  - `NodeRegistry(RedisAsyncCommands<String, String> redis, NodeIdentity self, Duration ttl)`：`beat(): CompletionStage<Boolean>`（刷新心跳；返回 `false` 表示上次写入的心跳已不在 Redis 中）、`resign(): CompletionStage<Long>`（删除心跳）。
  - `interface RevocationCheck`：`boolean isRevoked(String endpointId, String jti)`。
  - `RevocationCache(RedisAsyncCommands<String, String> redis, Clock clock) implements RevocationCheck`：`refresh(): CompletionStage<Integer>`（返回未过期的条目数）。
  - `JwtKeyRefresher(RedisAsyncCommands<String, String> redis, DeviceJwtVerifier verifier)`：`refresh(): CompletionStage<Integer>`（返回可用公钥数；Redis 中没有可用公钥时保留验签器里已有的）。

心跳按节点而不是按连接：每个节点一个带过期时间的键，值是本次启动的 `bootId`。吊销名单和公钥由后台定时拉到内存，建连时只查内存。吊销名单是有序集合，分值为失效时间，过了凭据的最长有效期就不再加载。

- [ ] **Step 1: 写失败的测试**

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

        await(registry.resign());
        assertNull(redis.get("aiot:node:broker-a:hb"));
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
        DeviceClaims claims = new DeviceClaims("tbox-017", "prod", "tenant-a", "tbox-m1-r3", 1L, "jti-1", NOW.plusSeconds(60));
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

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='ClusterSyncTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`NodeRegistry`、`RevocationCache`、`JwtKeyRefresher` 不存在。

- [ ] **Step 3: 实现心跳、吊销缓存与公钥同步**

创建 `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.RedisKeys;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.async.RedisAsyncCommands;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

/** 节点级心跳：每个 Broker 实例只维护一个带过期时间的键，不按连接续期。 */
public final class NodeRegistry {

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

    /** 正常退出时删除心跳，让平台立即看到节点离线，不必等过期。 */
    public CompletionStage<Long> resign() {
        return redis.del(RedisKeys.nodeHeartbeat(self.nodeId()));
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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='ClusterSyncTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 4, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): 节点级心跳、吊销名单与 JWT 公钥的内存同步"
```

---

### Task 8: `SessionActor` 与 `SessionSupervisor`

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`
- Create: `aiot-broker/src/main/resources/application.conf`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionTestKit.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java`

**Interfaces:**
- Consumes: `OrderedAckTracker`、`IngressTopicClassifier`（Task 4）；`IngressPublisher`、`SessionEventPublisher`（Task 5）；`SessionDirectory`、`NodeIdentity`（Task 6）；`SessionEvent`、`DisconnectReason`（Task 1）；`RawIngressEvent`、`SessionKey`、`IdGenerator`（Task 2）。
- Produces:
  - `record SessionContext(SessionKey sessionKey, String tenantId, String endpointId, long epoch, String remoteAddress, int keepAliveSeconds)`。
  - `record SessionServices(IngressPublisher ingress, SessionEventPublisher events, SessionDirectory directory, NodeIdentity node, int maxInFlightPerSession)`。
  - `SessionActor.create(SessionContext, SessionServices, OutboundFrameSink): Behavior<SessionActor.Command>`。命令：`InboundPublish(long epoch, String topic, int qos, boolean dup, Integer packetId, byte[] payload)`、`PersistSucceeded(long epoch, long rxSeq)`、`PersistFailed(long epoch, long rxSeq, Throwable cause)`、`DisconnectRequested(long epoch, DisconnectReason reason)`。
  - `interface SessionActor.OutboundFrameSink`：`void sendPubAck(long epoch, int packetId)`、`void closeConnection(long epoch, DisconnectReason reason)`。实现方必须是非阻塞的。
  - `SessionSupervisor.create(SessionServices): Behavior<SessionSupervisor.Command>`。命令：`OpenSession(SessionContext session, SessionActor.OutboundFrameSink sink)`、`RoutePublish(SessionKey sessionKey, SessionActor.InboundPublish publish)`、`CloseSession(SessionKey sessionKey, long epoch, DisconnectReason reason)`。
  - 测试辅助 `SessionTestKit`：`NODE`、`context(String clientId, long epoch)`、`ManualIngress`（手动完成或失败每次写入）、`RecordingIngress`、`RecordingEvents`、`InMemoryDirectory`（`registered`、`unregistered`、`available`、`gate`）、`RecordingSink`（`pubAcks`、`closes`）。Task 10 复用。

一条连接对应一个 `SessionActor`，生命周期与连接相同：创建时写出上线事件，停止时写出带原因码的下线事件并从目录注销。Actor 内不阻塞，Kafka 结果通过 `pipeToSelf` 回到邮箱；所有命令都带 `epoch`，代次不符的一律丢弃。QoS 1 首写失败或结果未知时不回 `PUBACK`，直接断开原连接，由终端重连后重发。`SessionSupervisor` 负责同节点抢占：同一终端的新连接到达时关闭旧连接，旧连接的原因码为 `SUPERSEDED`。

- [ ] **Step 1: 写测试辅助与失败的测试**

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

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** 会话层与接入层测试共用的内存替身。 */
public final class SessionTestKit {

    public static final NodeIdentity NODE = new NodeIdentity("broker-test", "boot-1");

    private SessionTestKit() {}

    public static SessionContext context(String clientId, long epoch) {
        return new SessionContext(new SessionKey("prod", clientId), "tenant-a", clientId, epoch, "10.0.0.8:50123", 60);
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
        public volatile boolean available = true;
        public volatile CompletableFuture<Void> gate = CompletableFuture.completedFuture(null);
        private final AtomicLong epochs = new AtomicLong(1000L);

        @Override
        public CompletionStage<Registration> register(SessionKey key) {
            registered.add(key.canonicalKey());
            if (!available) {
                return CompletableFuture.failedFuture(new IllegalStateException("directory unavailable"));
            }
            return gate.thenApply(open -> new Registration(epochs.incrementAndGet(), "", ""));
        }

        @Override
        public CompletionStage<Boolean> unregister(SessionKey key, long epoch) {
            unregistered.add(key.canonicalKey() + "@" + epoch);
            return CompletableFuture.completedFuture(true);
        }
    }

    public static final class RecordingSink implements SessionActor.OutboundFrameSink {
        public final BlockingQueue<Integer> pubAcks = new LinkedBlockingQueue<>();
        public final BlockingQueue<DisconnectReason> closes = new LinkedBlockingQueue<>();

        @Override
        public void sendPubAck(long epoch, int packetId) {
            pubAcks.add(packetId);
        }

        @Override
        public void closeConnection(long epoch, DisconnectReason reason) {
            closes.add(reason);
        }
    }
}
```

创建 `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorTest.java
package com.aiot.broker.session;

import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.ManualIngress;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingSink;
import com.aiot.common.model.IngressPriority;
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

class SessionActorTest {

    private static final ActorTestKit testKit = ActorTestKit.create();
    private static final long EPOCH = 17L;

    private ManualIngress ingress;
    private RecordingEvents events;
    private InMemoryDirectory directory;
    private RecordingSink sink;
    private ActorRef<SessionActor.Command> actor;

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
            SessionTestKit.context("tbox-01", EPOCH),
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
        assertEquals("tenant-a", first.event().tenantId());
        assertEquals(EPOCH, first.event().epoch());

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
        assertEquals("tenant-a", online.getTenantId());
        assertEquals(EPOCH, online.getEpoch());
        assertEquals("broker-test", online.getNodeId());
        assertEquals("boot-1", online.getBootId());
        assertEquals("10.0.0.8:50123", online.getRemoteAddress());
        assertEquals(60, online.getKeepAliveSeconds());
        assertEquals(16, online.getEventId().size());

        actor.tell(new SessionActor.DisconnectRequested(EPOCH, DisconnectReason.KEEPALIVE_TIMEOUT));

        SessionEvent offline = events.take();
        assertEquals(SessionEventType.OFFLINE, offline.getType());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, offline.getReason());
        assertEquals(EPOCH, offline.getEpoch());
        assertEquals(DisconnectReason.KEEPALIVE_TIMEOUT, sink.closes.poll(3, TimeUnit.SECONDS));
        awaitUnregistered("prod:tbox-01@17");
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
        actor.tell(publish(EPOCH - 1, "aiot/v1/prod/tbox-01/up/telemetry", 1, 41));
        actor.tell(new SessionActor.DisconnectRequested(EPOCH - 1, DisconnectReason.SUPERSEDED));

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

    private static SessionActor.InboundPublish publish(String topic, int qos, Integer packetId) {
        return publish(EPOCH, topic, qos, packetId);
    }

    private static SessionActor.InboundPublish publish(long epoch, String topic, int qos, Integer packetId) {
        return new SessionActor.InboundPublish(epoch, topic, qos, false, packetId, new byte[]{1, 2});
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
import com.aiot.common.model.SessionKey;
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
    private static final SessionKey KEY = new SessionKey("prod", "tbox-01");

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
    void newerConnectionOfTheSameEndpointSupersedesTheOlderOne() throws Exception {
        RecordingSink older = new RecordingSink();
        RecordingSink newer = new RecordingSink();

        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 1L), older));
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), newer));

        assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
        SessionEvent offline = takeEvent(SessionEventType.OFFLINE);
        assertEquals(1L, offline.getEpoch());
        assertEquals(DisconnectReason.SUPERSEDED, offline.getReason());

        // 旧连接残留的上行不再进入会话，新连接的上行正常路由
        supervisor.tell(new SessionSupervisor.RoutePublish(KEY, publish(1L, 5)));
        supervisor.tell(new SessionSupervisor.RoutePublish(KEY, publish(2L, 6)));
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
    void closeRequestOfAnOlderEpochDoesNotTouchTheCurrentSession() throws Exception {
        RecordingSink current = new RecordingSink();
        supervisor.tell(new SessionSupervisor.OpenSession(SessionTestKit.context("tbox-01", 2L), current));

        supervisor.tell(new SessionSupervisor.CloseSession(KEY, 1L, DisconnectReason.CONNECTION_LOST));
        assertNull(current.closes.poll(200, TimeUnit.MILLISECONDS));

        supervisor.tell(new SessionSupervisor.CloseSession(KEY, 2L, DisconnectReason.NORMAL_DISCONNECT));
        assertEquals(DisconnectReason.NORMAL_DISCONNECT, current.closes.poll(3, TimeUnit.SECONDS));
        assertEquals(DisconnectReason.NORMAL_DISCONNECT, takeEvent(SessionEventType.OFFLINE).getReason());
    }

    private SessionEvent takeEvent(SessionEventType type) throws InterruptedException {
        SessionEvent event = events.take();
        while (event.getType() != type) {
            event = events.take();
        }
        return event;
    }

    private static SessionActor.InboundPublish publish(long epoch, int packetId) {
        return new SessionActor.InboundPublish(epoch, "aiot/v1/prod/tbox-01/up/telemetry", 1, false, packetId, new byte[]{1});
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorTest,SessionSupervisorTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`SessionActor`、`SessionSupervisor`、`SessionContext`、`SessionServices` 不存在。

- [ ] **Step 3: 实现会话 Actor 与监管器**

`application.conf` 关闭了 Pekko 的 JVM 关闭钩子：下线事件要在 Actor 停止时写出，停机顺序由 Task 11 的 `BrokerRuntime` 控制。

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java
package com.aiot.broker.session;

import com.aiot.common.model.SessionKey;

/** 一条已通过鉴权并取得连接代次的连接。身份字段全部来自 JWT，不来自载荷。 */
public record SessionContext(
    SessionKey sessionKey,
    String tenantId,
    String endpointId,
    long epoch,
    String remoteAddress,
    int keepAliveSeconds
) {}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java
package com.aiot.broker.session;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.SessionEventPublisher;

public record SessionServices(
    IngressPublisher ingress,
    SessionEventPublisher events,
    SessionDirectory directory,
    NodeIdentity node,
    int maxInFlightPerSession
) {}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.IngressPublisher;
import com.aiot.broker.ingress.IngressTopicClassifier;
import com.aiot.common.id.IdGenerator;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
import com.google.protobuf.ByteString;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.PostStop;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

/**
 * 一条连接对应一个 SessionActor，连接结束即销毁，不保留任何跨连接状态。
 * 启动时写上线事件，停止时写带原因码的下线事件并清除目录归属。
 */
public final class SessionActor extends AbstractBehavior<SessionActor.Command> {

    private static final Logger log = LoggerFactory.getLogger(SessionActor.class);

    public sealed interface Command permits InboundPublish, PersistSucceeded, PersistFailed, DisconnectRequested {}

    public record InboundPublish(
        long epoch,
        String topic,
        int qos,
        boolean dup,
        Integer packetId,
        byte[] payload
    ) implements Command {}

    public record PersistSucceeded(long epoch, long rxSeq) implements Command {}

    public record PersistFailed(long epoch, long rxSeq, Throwable cause) implements Command {}

    public record DisconnectRequested(long epoch, DisconnectReason reason) implements Command {}

    public interface OutboundFrameSink {
        void sendPubAck(long epoch, int packetId);
        void closeConnection(long epoch, DisconnectReason reason);
    }

    private final SessionContext session;
    private final SessionServices services;
    private final OutboundFrameSink outboundSink;
    private final OrderedAckTracker ackTracker;
    private final IngressTopicClassifier classifier = new IngressTopicClassifier();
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
        this.ackTracker = new OrderedAckTracker(services.maxInFlightPerSession());
        publishSessionEvent(
            baseEvent(SessionEventType.ONLINE)
                .setRemoteAddress(session.remoteAddress())
                .setKeepAliveSeconds(session.keepAliveSeconds())
                .build()
        );
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
            .onMessage(InboundPublish.class, this::onInboundPublish)
            .onMessage(PersistSucceeded.class, this::onPersistSucceeded)
            .onMessage(PersistFailed.class, this::onPersistFailed)
            .onMessage(DisconnectRequested.class, this::onDisconnect)
            .onSignal(PostStop.class, signal -> onPostStop())
            .build();
    }

    private Behavior<Command> onInboundPublish(InboundPublish msg) {
        if (msg.epoch() != session.epoch()) {
            return this;
        }
        long rxSeq;
        if (msg.qos() == 1) {
            if (msg.packetId() == null) {
                return closeAndStop(DisconnectReason.PROTOCOL_ERROR);
            }
            try {
                rxSeq = ackTracker.register(msg.packetId());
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
            session.tenantId(),
            session.endpointId(),
            session.epoch(),
            rxSeq,
            classifier.classify(msg.topic()),
            msg.topic(),
            msg.qos(),
            msg.dup(),
            msg.packetId(),
            Instant.now(),
            msg.payload()
        );

        getContext().pipeToSelf(
            services.ingress().publish(event),
            (IngressPublisher.PublishReceipt receipt, Throwable err) -> err != null
                ? new PersistFailed(session.epoch(), rxSeq, err)
                : new PersistSucceeded(session.epoch(), rxSeq)
        );
        return this;
    }

    private Behavior<Command> onPersistSucceeded(PersistSucceeded msg) {
        if (msg.epoch() != session.epoch() || msg.rxSeq() <= 0) {
            return this;
        }
        List<Integer> readyPacketIds = ackTracker.markPersisted(msg.rxSeq());
        for (int packetId : readyPacketIds) {
            outboundSink.sendPubAck(session.epoch(), packetId);
        }
        return this;
    }

    private Behavior<Command> onPersistFailed(PersistFailed msg) {
        if (msg.epoch() != session.epoch()) {
            return this;
        }
        if (msg.rxSeq() <= 0) {
            // QoS 0 不承诺送达：丢弃，连接保持
            log.debug("Dropped QoS 0 uplink of {}: {}", session.sessionKey().canonicalKey(), msg.cause().toString());
            return this;
        }
        // QoS 1 首写失败或结果未知：不能回 PUBACK，断开原连接，由终端重连后重发
        log.warn("Kafka first write failed for {} epoch={}: {}",
            session.sessionKey().canonicalKey(), session.epoch(), msg.cause().toString());
        return closeAndStop(DisconnectReason.PERSIST_FAILED);
    }

    private Behavior<Command> onDisconnect(DisconnectRequested msg) {
        if (msg.epoch() != session.epoch()) {
            return this;
        }
        return closeAndStop(msg.reason());
    }

    private Behavior<Command> closeAndStop(DisconnectReason reason) {
        closeReason = reason;
        outboundSink.closeConnection(session.epoch(), reason);
        return Behaviors.stopped();
    }

    private Behavior<Command> onPostStop() {
        publishSessionEvent(baseEvent(SessionEventType.OFFLINE).setReason(closeReason).build());
        services.directory().unregister(session.sessionKey(), session.epoch()).whenComplete((removed, err) -> {
            if (err != null) {
                log.warn("Directory unregister failed for {} epoch={}: {}",
                    session.sessionKey().canonicalKey(), session.epoch(), err.toString());
            }
        });
        return this;
    }

    private SessionEvent.Builder baseEvent(SessionEventType type) {
        return SessionEvent.newBuilder()
            .setEventId(ByteString.copyFrom(IdGenerator.toBytes(IdGenerator.nextUuidV7())))
            .setType(type)
            .setScope(session.sessionKey().scope())
            .setTenantId(session.tenantId())
            .setEndpointId(session.endpointId())
            .setEpoch(session.epoch())
            .setNodeId(services.node().nodeId())
            .setBootId(services.node().bootId())
            .setOccurredAtMs(System.currentTimeMillis());
    }

    private void publishSessionEvent(SessionEvent event) {
        services.events().publish(event).whenComplete((ok, err) -> {
            if (err != null) {
                log.error("Session event {} lost for {} epoch={}: {}",
                    event.getType(), session.sessionKey().canonicalKey(), session.epoch(), err.toString());
            }
        });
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

/** 本节点全部会话的根监管器：按会话键路由，并在同一终端的新连接到来时关闭旧连接。 */
public final class SessionSupervisor extends AbstractBehavior<SessionSupervisor.Command> {

    public sealed interface Command permits OpenSession, RoutePublish, CloseSession, SessionStopped {}

    public record OpenSession(SessionContext session, SessionActor.OutboundFrameSink sink) implements Command {}

    public record RoutePublish(SessionKey sessionKey, SessionActor.InboundPublish publish) implements Command {}

    public record CloseSession(SessionKey sessionKey, long epoch, DisconnectReason reason) implements Command {}

    private record SessionStopped(String canonicalKey, long epoch) implements Command {}

    private record ActiveSession(long epoch, ActorRef<SessionActor.Command> ref) {}

    private final SessionServices services;
    private final Map<String, ActiveSession> sessions = new HashMap<>();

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
            .onMessage(RoutePublish.class, this::onRoutePublish)
            .onMessage(CloseSession.class, this::onCloseSession)
            .onMessage(SessionStopped.class, this::onSessionStopped)
            .build();
    }

    private Behavior<Command> onOpenSession(OpenSession msg) {
        SessionContext session = msg.session();
        String key = session.sessionKey().canonicalKey();
        ActiveSession existing = sessions.get(key);
        if (existing != null) {
            if (session.epoch() <= existing.epoch()) {
                // 并发 CONNECT 时旧连接的 OpenSession 可能晚到：它已收到 CONNACK 却不会有 SessionActor，必须关闭
                msg.sink().closeConnection(session.epoch(), DisconnectReason.SUPERSEDED);
                return this;
            }
            existing.ref().tell(new SessionActor.DisconnectRequested(existing.epoch(), DisconnectReason.SUPERSEDED));
        }
        String actorName = "session-" + Integer.toHexString(key.hashCode()) + "-" + session.epoch();
        ActorRef<SessionActor.Command> ref = getContext().spawn(
            SessionActor.create(session, services, msg.sink()),
            actorName
        );
        getContext().watchWith(ref, new SessionStopped(key, session.epoch()));
        sessions.put(key, new ActiveSession(session.epoch(), ref));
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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorTest,SessionSupervisorTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 10, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): 连接内会话 Actor、上下线事件与同节点抢占"
```

---

### Task 9: Topic 权限与本地校时快路径

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/TopicAcl.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttTimeSyncHandler.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/TopicAclTest.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTimeSyncHandlerTest.java`

**Interfaces:**
- Consumes: `DeviceClaims`（Task 3）。
- Produces:
  - `TopicAcl(DeviceClaims claims)`：`canPublish(String topic): boolean`（只允许 `aiot/v1/{scope}/{endpointId}/up/` 之下、不含通配符的 Topic）、`canSubscribe(String topicFilter): boolean`（只允许 `aiot/v1/{scope}/{endpointId}/down/` 之下的过滤器）。
  - `MqttTimeSyncHandler.isTimeSyncTopic(String topic): boolean`（Topic 以 `/up/time` 结尾）、`MqttTimeSyncHandler.replyFastPath(ChannelHandlerContext ctx, String requestTopic, ByteBuf payload)`：读取请求前 8 字节的 `t1`，在同前缀的 `/down/time` 上以 QoS 0 回复 24 字节的 `t1, t2, t3`（大端 `long`，UTC 毫秒）。不释放入参 `payload`。

权限完全由 JWT 里的身份推出：终端只能在自己的命名空间里发布和订阅。校时请求由 Broker 在 EventLoop 上直接回复，不写 Kafka；`t4` 与偏差计算在终端完成。

- [ ] **Step 1: 写失败的测试**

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
        new DeviceClaims("tbox-017", "prod", "tenant-a", "tbox-m1-r3", 1L, "jti-1", Instant.MAX)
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

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='TopicAclTest,MqttTimeSyncHandlerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`TopicAcl`、`MqttTimeSyncHandler` 不存在。

- [ ] **Step 3: 实现权限判断与校时回复**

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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='TopicAclTest,MqttTimeSyncHandlerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 5, Failures: 0, Errors: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): 按 JWT 身份限定的 Topic 权限与本地 QoS 0 校时"
```

---

### Task 10: Netty MQTT 接入

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerNettyConfig.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttTestClient.java`
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/MqttBrokerTest.java`

**Interfaces:**
- Consumes: `DeviceJwtVerifier`、`DeviceJwtIssuer`、`DeviceClaims`（Task 3）；`RevocationCheck`（Task 7）；`SessionDirectory`（Task 6）；`SessionSupervisor`、`SessionActor`、`SessionContext`、`SessionTestKit`（Task 8）；`TopicAcl`、`MqttTimeSyncHandler`（Task 9）。
- Produces:
  - `record BrokerNettyConfig(...)`：`defaults(String host, int port)`、`withLimits(int maxMqttFrameBytes, int minKeepAliveSeconds, int maxKeepAliveSeconds)`。默认报文上限 128 KiB、Keep Alive 30 到 300 秒、TLS 握手超时 10 秒。
  - `record ConnectionServices(BrokerNettyConfig config, DeviceJwtVerifier verifier, RevocationCheck revocations, SessionDirectory directory, ActorRef<SessionSupervisor.Command> supervisor, Clock clock)`。
  - `MqttBrokerServer(ConnectionServices services, SslContext sslContext)`（`sslContext` 为 `null` 时明文监听）：`start(): int`（返回实际监听端口）、`stopAccepting()`、`close()`。
  - 测试辅助 `MqttTestClient`：`MqttTestClient(int port)`、`MqttTestClient(int port, SslContext sslContext)`、`send(MqttMessage...)`、`expect(Class<T>): T`、`poll(long millis): Object`、`awaitClosedByServer(): boolean`、`close()`；静态工厂 `connect(String clientId, String jwt, int keepAliveSeconds)`、`connect(MqttVersion, String, String, int)`、`publish(String topic, MqttQoS qos, int packetId, byte[] payload)`。Task 11 复用。

每条连接一个 `MqttConnectionHandler`，在 EventLoop 上只做校验、复制载荷和转交，不做任何阻塞操作。`CONNECT` 的处理顺序是：协议版本 → Client ID 与 Keep Alive → 验签 → Client ID 是否等于 JWT 的 `sub`、是否被吊销 → 写会话目录取得 `epoch` → 回 `CONNACK`。先验签再写目录，验签失败的连接不会影响已在线的旧连接。

| 情况 | `CONNACK` 返回码 |
| --- | --- |
| 协议版本不是 3.1.1 | `0x01`（MQTT 5 客户端收到 `0x84`） |
| Client ID 为空，或 Keep Alive 超出允许范围 | `0x02` |
| 会话目录不可用或超时 | `0x03` |
| 没有 JWT、无法解析、算法或签名不对、已过期 | `0x04` |
| 已吊销，或 Client ID 与 `sub` 不一致 | `0x05` |

写目录是异步的。等待期间关闭自动读，但解码器可能已经解出了紧跟在 `CONNECT` 后面的报文（MQTT 3.1.1 允许终端不等 `CONNACK` 就发送），这些报文暂存在一个上限 16 条的队列里，目录返回后按序处理。已回拒绝码的连接进入 `REJECTED` 状态，同一批读到的后续报文全部丢弃。

连接建立后：`PUBLISH` 先过 Topic 权限，越权即断开（3.1.1 没有发布拒绝报文）；QoS 0 的校时请求本地直回；其余上行复制成独占 `byte[]` 后交给 `SessionSupervisor`。`SUBSCRIBE` 只校验范围并回 `SUBACK`，不改变路由。QoS 2、第二个 `CONNECT` 等首版不支持的报文一律断开。读空闲超过 1.5 倍 Keep Alive 即断开。`Session Present` 恒为 0。

- [ ] **Step 1: 写测试客户端与失败的测试**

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
            .cleanSession(false);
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
import com.aiot.common.model.IngressPriority;
import com.aiot.common.model.RawIngressEvent;
import com.aiot.contract.v1.DisconnectReason;
import com.aiot.contract.v1.SessionEvent;
import com.aiot.contract.v1.SessionEventType;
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
            Clock.systemUTC()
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
            assertEquals("tenant-a", uplink.tenantId());
            assertEquals("tbox-017", uplink.endpointId());
            assertEquals(1001L, uplink.epoch());
            assertArrayEquals(frame, uplink.payload());

            SessionEvent online = events.take();
            assertEquals(SessionEventType.ONLINE, online.getType());
            assertEquals(1001L, online.getEpoch());
            assertEquals(60, online.getKeepAliveSeconds());
            assertTrue(online.getRemoteAddress().startsWith("127.0.0.1:"));
        }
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
        return new DeviceClaims(endpointId, "prod", "tenant-a", "tbox-m1-r3", 1L, "jti-" + endpointId, expiresAt);
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`MqttBrokerServer`、`ConnectionServices`、`BrokerNettyConfig` 不存在。

- [ ] **Step 3: 实现接入层**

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

/** 每条连接的 Handler 共享的依赖。 */
public record ConnectionServices(
    BrokerNettyConfig config,
    DeviceJwtVerifier verifier,
    RevocationCheck revocations,
    SessionDirectory directory,
    ActorRef<SessionSupervisor.Command> supervisor,
    Clock clock
) {}
```

创建 `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`：

```java
// aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java
package com.aiot.broker.transport;

import com.aiot.broker.directory.SessionDirectory.Registration;
import com.aiot.broker.session.SessionActor;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.InvalidTokenException;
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
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPubAckMessage;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.handler.codec.mqtt.MqttUnsubscribeMessage;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Inet6Address;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;

/**
 * 一条 MQTT 连接的入站处理。全部逻辑运行在该连接的 EventLoop 上，不做任何阻塞调用：
 * JWT 在内存中验签，会话目录注册是异步的，注册完成前暂停读取。
 */
public final class MqttConnectionHandler extends SimpleChannelInboundHandler<MqttMessage> {

    private static final Logger log = LoggerFactory.getLogger(MqttConnectionHandler.class);

    private enum State { AWAITING_CONNECT, REGISTERING, CONNECTED, REJECTED }

    private static final int MAX_PACKETS_BEHIND_CONNECT = 16;

    private final ConnectionServices services;
    // MQTT 3.1.1 允许终端不等 CONNACK 就紧跟 CONNECT 发送报文，目录注册完成前先暂存
    private final ArrayDeque<MqttMessage> packetsBehindConnect = new ArrayDeque<>();

    private State state = State.AWAITING_CONNECT;
    private SessionKey sessionKey;
    private TopicAcl acl;
    private long epoch;
    private DisconnectReason closeReason = DisconnectReason.CONNECTION_LOST;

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
                if (packetsBehindConnect.size() >= MAX_PACKETS_BEHIND_CONNECT) {
                    ctx.close();
                } else {
                    packetsBehindConnect.add(ReferenceCountUtil.retain(msg));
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
        // 目录返回前不读取后续报文，避免终端紧跟 CONNECT 发出的 PUBLISH 在会话建立前到达
        ctx.channel().config().setAutoRead(false);
        try {
            services.directory().register(sessionKey).whenComplete((registration, error) ->
                ctx.executor().execute(() -> onRegistered(ctx, claims, keepAlive, registration, error)));
        } catch (RuntimeException e) {
            onRegistered(ctx, claims, keepAlive, null, e);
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
            services.directory().unregister(sessionKey, registration.epoch());
            return;
        }
        this.epoch = registration.epoch();
        this.state = State.CONNECTED;
        long readerIdleSeconds = Math.round(keepAlive * 1.5);
        ctx.pipeline().replace("idleHandler", "idleHandler", new IdleStateHandler(readerIdleSeconds, 0, 0, TimeUnit.SECONDS));

        // 纯非阻塞 tell 给 SessionSupervisor，避免在 Netty EventLoop 中同步创建 Actor
        services.supervisor().tell(new SessionSupervisor.OpenSession(
            new SessionContext(sessionKey, claims.tenantId(), claims.endpointId(), epoch, formatRemoteAddress(ch.remoteAddress()), keepAlive),
            new ChannelSink(ch, epoch)
        ));

        ctx.writeAndFlush(connAck(MqttConnectReturnCode.CONNECTION_ACCEPTED));
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            try {
                if (ch.isActive()) {
                    dispatch(ctx, queued);
                }
            } finally {
                ReferenceCountUtil.release(queued);
            }
        }
        ch.config().setAutoRead(true);
    }

    private void handlePublish(ChannelHandlerContext ctx, MqttPublishMessage msg) {
        String topic = msg.variableHeader().topicName();
        MqttQoS qos = msg.fixedHeader().qosLevel();
        if (qos == MqttQoS.EXACTLY_ONCE) {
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
        // 跨入 Actor 邮箱前复制为独占字节数组，入站 ByteBuf 由 autoRelease 释放
        ByteBuf buf = msg.payload();
        byte[] copy = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), copy);

        Integer packetId = (qos == MqttQoS.AT_LEAST_ONCE) ? msg.variableHeader().packetId() : null;
        services.supervisor().tell(new SessionSupervisor.RoutePublish(
            sessionKey,
            new SessionActor.InboundPublish(epoch, topic, qos.value(), msg.fixedHeader().isDup(), packetId, copy)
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
                subAck.addGrantedQos(MqttQoS.AT_LEAST_ONCE);
            }
        }
        ctx.writeAndFlush(subAck.build());
    }

    private void reject(ChannelHandlerContext ctx, MqttConnectReturnCode code) {
        this.state = State.REJECTED;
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
        MqttMessage queued;
        while ((queued = packetsBehindConnect.poll()) != null) {
            ReferenceCountUtil.release(queued);
        }
        if (state == State.CONNECTED) {
            services.supervisor().tell(new SessionSupervisor.CloseSession(sessionKey, epoch, closeReason));
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("Closing MQTT channel due to exception: {}", cause.toString());
        closeWith(ctx, cause instanceof DecoderException ? DisconnectReason.PROTOCOL_ERROR : DisconnectReason.CONNECTION_LOST);
    }

    /** SessionActor 写回本连接的出口。所有写操作切回 EventLoop，并校验连接代次。 */
    private record ChannelSink(Channel ch, long boundEpoch) implements SessionActor.OutboundFrameSink {

        @Override
        public void sendPubAck(long targetEpoch, int packetId) {
            ch.eventLoop().execute(() -> {
                if (targetEpoch == boundEpoch && ch.isActive()) {
                    ch.writeAndFlush(new MqttPubAckMessage(
                        new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
                        MqttMessageIdVariableHeader.from(packetId)
                    ));
                }
            });
        }

        @Override
        public void closeConnection(long targetEpoch, DisconnectReason reason) {
            ch.eventLoop().execute(() -> {
                if (targetEpoch == boundEpoch && ch.isActive()) {
                    ch.close();
                }
            });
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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 17, Failures: 0, Errors: 0`，输出中没有 `LEAK`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): Netty MQTT 3.1.1 接入，CONNECT 验签、目录注册与隐式订阅"
```

---

### Task 11: Spring Boot 装配与端到端验证

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/BrokerApplication.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`
- Create: `aiot-broker/src/main/resources/application.yml`
- Create: `aiot-broker/src/main/resources/logback-spring.xml`
- Test: `aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java`

**Interfaces:**
- Consumes: Task 3 到 Task 10 的全部组件；`MqttTestClient`（Task 10）。需要本机 Docker：测试启动 `valkey/valkey:8-alpine` 与 `apache/kafka-native:4.1.0`。
- Produces:
  - `record BrokerProperties`（`@ConfigurationProperties("aiot.broker")`）：`nodeId`、`mqttHost`、`mqttPort`、`tlsEnabled`、`tlsCertificate`、`tlsPrivateKey`、`redisUri`、`redisTimeout`、`kafkaBootstrapServers`、`kafkaMaxInFlight`、`maxMqttFrameBytes`、`minKeepAliveSeconds`、`maxKeepAliveSeconds`、`maxInFlightPerSession`、`heartbeatInterval`、`heartbeatTtl`、`syncInterval`。
  - `BrokerRuntime(BrokerProperties) implements SmartLifecycle`：`start()`、`stop()`、`isRunning()`、`mqttPort(): int`。
  - 可执行应用 `com.aiot.broker.BrokerApplication`。

`BrokerRuntime` 按依赖顺序装配并拥有全部资源。启动时先加载公钥、吊销名单并写出首个心跳，任何一步失败都让进程启动失败，不带着空状态接入终端；TLS 开启而没有证书时同样拒绝启动。

停机顺序决定了下线事件能否写出，不能调换：停止定时任务 → 停止接受新连接 → 终止 `ActorSystem`（每个会话写出原因为 `BROKER_SHUTDOWN` 的下线事件并注销目录）→ 关闭存量连接 → 刷出并关闭 Kafka 生产者 → 删除节点心跳 → 关闭 Redis。

Lettuce 设为断开时拒绝命令（而不是排队）并启用命令超时，Redis 不可用时建连路径才能及时返回 `0x03`。

- [ ] **Step 1: 写失败的端到端测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/BrokerApplicationTest.java
package com.aiot.broker;

import com.aiot.broker.config.BrokerProperties;
import com.aiot.broker.transport.MqttTestClient;
import com.aiot.common.auth.DeviceClaims;
import com.aiot.common.auth.DeviceJwtIssuer;
import com.aiot.common.auth.EcKeys;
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
            "tbox-017", "prod", "tenant-a", "tbox-m1-r3", 1L, "jti-1", Instant.now().plusSeconds(600)
        ));
        byte[] frame = {0x23, 0x23, 0x02, (byte) 0xFE};
        long epoch;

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
            assertTrue(redis.sismember("aiot:node:broker-it:" + bootId + ":sessions", "prod:tbox-017"));

            client.send(MqttTestClient.publish("aiot/v1/prod/tbox-017/up/telemetry", MqttQoS.AT_LEAST_ONCE, 7, frame));
            assertEquals(7, client.expect(MqttPubAckMessage.class).variableHeader().messageId());

            client.send(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false, MqttQoS.AT_MOST_ONCE, false, 0)));
            assertTrue(client.awaitClosedByServer());
        }

        List<ConsumerRecord<String, byte[]>> telemetry = consume("aiot.ingress.telemetry.v1", "prod:tenant-a:tbox-017", 1);
        ConsumerRecord<String, byte[]> uplink = telemetry.getFirst();
        assertEquals("prod:tenant-a:tbox-017", uplink.key());
        assertArrayEquals(frame, uplink.value());
        assertEquals("uplink", header(uplink, "kind"));
        assertEquals("aiot/v1/prod/tbox-017/up/telemetry", header(uplink, "mqttTopic"));
        assertEquals(Long.toString(epoch), header(uplink, "epoch"));

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tenant-a:tbox-017", 2);
        SessionEvent online = SessionEvent.parseFrom(control.get(0).value());
        SessionEvent offline = SessionEvent.parseFrom(control.get(1).value());
        assertEquals("session", header(control.get(0), "kind"));
        assertEquals("prod:tenant-a:tbox-017", control.get(0).key());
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
            "tbox-018", "prod", "tenant-a", "tbox-m1-r3", 1L, "jti-2", Instant.now().plusSeconds(600)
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

        List<ConsumerRecord<String, byte[]>> control = consume("aiot.ingress.control.v1", "prod:tenant-a:tbox-018", 2);
        SessionEvent offline = SessionEvent.parseFrom(control.get(1).value());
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
            KAFKA.getBootstrapServers(), 1000, 131072, 30, 300, 64,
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

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerApplicationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`BrokerApplication`、`BrokerRuntime`、`BrokerProperties` 不存在。

- [ ] **Step 3: 实现配置、装配与启动类**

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
    @DefaultValue("131072") int maxMqttFrameBytes,
    @DefaultValue("30") int minKeepAliveSeconds,
    @DefaultValue("300") int maxKeepAliveSeconds,
    @DefaultValue("64") int maxInFlightPerSession,
    @DefaultValue("5s") Duration heartbeatInterval,
    @DefaultValue("15s") Duration heartbeatTtl,
    @DefaultValue("2s") Duration syncInterval
) {}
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
import com.aiot.broker.session.SessionServices;
import com.aiot.broker.session.SessionSupervisor;
import com.aiot.broker.transport.ConnectionServices;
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

/** 按依赖顺序装配并启动 Broker，停止时按相反顺序释放，保证下线事件在 Kafka 生产者关闭前写出。 */
@Component
public class BrokerRuntime implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BrokerRuntime.class);

    private final BrokerProperties properties;

    private RedisClient redisClient;
    private StatefulRedisConnection<String, String> redisConnection;
    private NodeRegistry nodeRegistry;
    private KafkaIngressPublisher publisher;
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
        actorSystem = ActorSystem.create(
            SessionSupervisor.create(new SessionServices(
                publisher, publisher, directory, node, properties.maxInFlightPerSession()
            )),
            "aiot-broker"
        );

        BrokerNettyConfig nettyConfig = BrokerNettyConfig.defaults(properties.mqttHost(), properties.mqttPort())
            .withLimits(properties.maxMqttFrameBytes(), properties.minKeepAliveSeconds(), properties.maxKeepAliveSeconds());
        server = new MqttBrokerServer(
            new ConnectionServices(nettyConfig, verifier, revocations, directory, actorSystem, Clock.systemUTC()),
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
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                task.get().exceptionally(error -> {
                    log.warn("{} failed: {}", name, error.toString());
                    return null;
                });
            } catch (RuntimeException e) {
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
        if (publisher != null) {
            publisher.close();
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

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerApplicationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 3, Failures: 0, Errors: 0`。首次运行需要拉取两个容器镜像。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src
git commit -m "feat(broker): Spring Boot 装配、有序停机与 Valkey/Kafka 端到端测试"
```

---

### Task 12: 运行手册与全量回归

**Files:**
- Create: `docs/ops/broker-runbook.md`

**Interfaces:**
- Consumes: `BrokerProperties` 的配置项与默认值（Task 11）；`RedisKeys` 的键约定（Task 6）；Kafka 记录格式（Task 5）；`CONNACK` 返回码与断开原因码（Task 10、Task 1）。
- Produces:
  - `docs/ops/broker-runbook.md`：启动前提、配置项、Redis 键、公钥发布与吊销操作、Kafka 记录格式、拒绝与断开原因、调优基线、停机顺序、冒烟验证命令、门槛 2 验证记录表。

手册里的每个默认值、键名和原因码都必须与代码一致。写完后对照 `BrokerProperties`、`RedisKeys` 和 `session_event.proto` 核对一遍。

- [ ] **Step 1: 编写运行手册**

创建 `docs/ops/broker-runbook.md`：

````markdown
# aiot-broker 运行手册：接入与上行

适用于完成「Broker 接入与上行」计划后的 `aiot-broker`。下行投递、跨节点踢线、自保护阈值与发布排空尚未实现，上线前不得把它当作完整的生产 Broker。

## 1. 启动前提

| 依赖 | 要求 |
| --- | --- |
| Redis / Valkey | 主从加自动故障切换（如 Sentinel）。**不使用 Redis Cluster**：建连脚本会修改上一个持有节点的会话集合，该键无法与会话键落在同一槽位。 |
| Kafka | 预先创建 `aiot.ingress.control.v1`、`aiot.ingress.telemetry.v1`、`aiot.ingress.history.v1`，关闭自动建 Topic。生产起点：3 副本、`min.insync.replicas=2`、`unclean.leader.election.enable=false`、`cleanup.policy=delete`。 |
| TLS | PEM 格式的服务端证书链与 PKCS#8 私钥，证书 SAN 覆盖 Bootstrap 下发的入口域名。 |
| JWT 公钥 | 启动前 Redis 中至少有一把公钥（见第 4 节），否则进程拒绝启动。 |
| 负载均衡 | 四层透传，TLS 在 Broker 终止。会话事件里的对端地址取自 TCP 连接，负载均衡不保留源地址时记录到的是负载均衡地址；本版不解析 PROXY protocol。 |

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

记录键为 `scope:tenantId:endpointId`，同一终端的上行与会话事件落在同一分区内有序。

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

- [ ] **Step 2: 全量回归**

Run: `mvn test`

Expected: PASS，`aiot-common` 12 个、`aiot-contract` 1 个、`aiot-broker` 55 个测试全部通过，Reactor Summary 四个模块均为 `SUCCESS`。

- [ ] **Step 3: 确认没有 `ByteBuf` 泄漏**

Run: `mvn test 2>&1 | grep -c 'LEAK:'`

Expected: 输出 `0`。

- [ ] **Step 4: 校验文档格式**

Run: `git add docs/ops/broker-runbook.md && git diff --cached --check`

Expected: 退出码 `0`，没有输出。

- [ ] **Step 5: 提交**

```bash
git add docs/ops/broker-runbook.md
git commit -m "docs(ops): aiot-broker 接入与上行运行手册"
```

---

## 完成标准

- `mvn test` 全部通过（68 个测试），输出中没有 `LEAK`。
- `BrokerApplicationTest` 在真实 Valkey 与 Kafka 上证明：终端凭 JWT 建连后目录指向本节点；QoS 1 上行在 Kafka 确认后收到 `PUBACK`，记录落在对应优先级 Topic；上线与下线事件落在 `aiot.ingress.control.v1`；断连后目录只保留 `epoch`；停机时存量会话的下线原因为 `BROKER_SHUTDOWN`，节点心跳被删除。
- `docs/ops/broker-runbook.md` 第 10 节中需要压测环境的四项（校时延迟、单机连接内存、重连风暴下的目录写入延迟、历史积压下的回执通道）不在本计划内执行，留待门槛 2 的压测环境。

## 与规格的对应

| 规格条目 | 实现位置 |
| --- | --- |
| 4 节：UUIDv7、`rxSeq`、`epoch` | Task 2、Task 8、Task 6 |
| 5.1 节：首写前分级，`PUBACK` 按 `rxSeq` 有序 | Task 4、Task 8 |
| 5.2 节第 1 条：入站校验与字节所有权 | Task 10 |
| 5.2 节第 2 条：校时旁路 | Task 9、Task 10 |
| 5.2 节第 3 至 5 条：稳定分区键、明确成功才确认、在途上限 | Task 5、Task 8 |
| 6.1 节第 2 条：会话上下线事件写入 control Topic | Task 1、Task 5、Task 8 |
| 7.1 节：EventLoop 独占写、Actor 串行、`epoch` 屏蔽旧回调 | Task 8、Task 10 |
| 7.2 节：目录只在建连断连时写、节点级心跳、Redis 不可用时拒绝新建连 | Task 6、Task 7、Task 10、Task 11 |
| 7.3 节第 4 条：先验签再抢占、同节点抢占、1.5 倍 Keep Alive 读空闲 | Task 8、Task 10 |
| 7.3 节第 5 条：连接内会话、隐式订阅、`Session Present=0` | Task 10 |
| 7.4 节第 5、6 条：ES256 本地验签、多版本公钥、拒收过期 JWT、吊销名单 | Task 3、Task 7、Task 10 |
| 8.3 节：连接记录所需的会话事件字段与断开原因码 | Task 1、Task 8 |
| 9 节门槛 2：依赖兼容 | Task 11、Task 12 |
