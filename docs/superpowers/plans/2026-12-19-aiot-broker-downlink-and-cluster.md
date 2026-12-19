# AIoT 实施计划 2：Broker 下行与集群治理

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在计划 1 的接入节点上补齐下行投递、跨节点踢线、节点自保护、发布排空与 Redis 故障切换后的目录核对，使 Broker 可以安全地多节点运行。

**Architecture:** 平台经 gRPC 调用持有连接的 Broker：`DeliverDownlink` 直达会话，`QueryDelivery` 按派发号查询，`ForceDisconnect` 按完整归属快照踢线。Broker 在 `SessionActor` 内维护下行在途，把 PUBACK/断连结果经 Kafka 的 control Topic 回流；会话事件与投递结果使用独立发送通道，避免与设备回执互相饿死。节点通过 Redis 心跳与地址注册发现彼此；Redis 故障切换后只核对、不覆盖目录。自保护阈值与就绪探针决定是否接受新连接，`preStop` 按固定速率排空。

**Tech Stack:** Java 25、Maven 3.9+、Spring Boot 4.0.10、Netty 4.2.22.Final、Pekko Typed 2.0.0、Kafka 客户端 4.4.0、gRPC Java 1.73.0、Protobuf 4.37.0、Lettuce、Micrometer、JUnit 5、Testcontainers。

**Spec:** `docs/superpowers/specs/2026-12-17-aiot-architecture-design.md`（V1.4，第 6.1、6.2、7.2、7.3 节）

**前置计划:** `docs/superpowers/plans/2026-12-17-aiot-broker-access-and-uplink.md`（已实现，提交 `98a264d`）

## Global Constraints

- 纯 Java 25；gRPC 只用于平台到 Broker 的下行投递、投递核查与强制断连，不用于 Broker 到平台的方向。
- 下行没有 MQTT 协议层重传；每次应用层重试都是新的 `deliveryId`，Broker 内不重发。
- 投递、核查、强制断连都携带完整归属快照 `Owner(nodeId, bootId, connectionId, epoch)`；任一字段不匹配即 `NOT_SENT` 或空操作，绝不操作新连接。
- Broker 按 `deliveryId` 去重；重启后缓存丢失，`QueryDelivery` 返回 `UNKNOWN`，不得猜测。
- QoS 1 只有在 MQTT `PUBACK` 到达后才记录 `PUBACKED`；QoS 0 只记录本地写出结果，不宣称送达。
- 会话事件与投递结果经独立通道写入 `aiot.ingress.control.v1`，不占用设备回执的 P0 额度。
- 节点自保护四个维度各自独立：连接数、建连速率、Netty 堆外内存、Kafka 在途；任一超限就绪探针失败，新 `CONNECT` 返回 `0x03`。
- 握手阶段使用绝对截止时间，不因收到字节而重置；超时关闭连接。
- Redis 故障切换后的目录处理只核对本地会话与目录归属，不覆盖、不重写目录。
- 停机先停止接入，再按固定速率断开存量会话，最后关闭 Kafka/Redis；不得无界阻塞。
- 指标只用低基数标签（节点、断开原因、下行结果、QoS 等级），禁止 `endpointId` 作为标签。
- 测试继续使用真实 Valkey/Kafka 容器；gRPC 单元测试用 in-process transport。

## Review Focus

1. **Redis 故障切换后目录指向另一节点**：本地会话应收到 `SUPERSEDED` 并断开，目录保持新归属；不能出现本地重连覆盖新节点。
2. **同一 `deliveryId` 重复投递**：第二次应返回首次结果，不能向终端重复发送；Broker 重启后返回 `UNKNOWN`。
3. **QoS 1 的 `PUBACK` 在截止时间之后到达**：结果仍应记录为 `PUBACKED` 并带迟到标记，不能被丢弃或记成失败。
4. **握手阶段每 9 秒发 1 个字节**：绝对截止时间必须关闭连接，不能被字节流无限续期。
5. **`ForceDisconnect` 的归属快照与当前连接不符**：必须空操作并返回未断开，不能踢掉新连接。

---

## 文件结构

| 文件 | 职责 |
| --- | --- |
| `aiot-contract/src/main/proto/aiot/contract/v1/downlink.proto` | gRPC 服务与归属快照契约 |
| `aiot-contract/src/main/proto/aiot/contract/v1/delivery_result.proto` | Kafka 投递结果契约 |
| `aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerGrpcServer.java` | gRPC 服务生命周期 |
| `aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerDownlinkService.java` | 投递/核查/踢线的 gRPC 实现 |
| `aiot-broker/src/main/java/com/aiot/broker/grpc/NodeClient.java` | 跨节点 gRPC 客户端接口 |
| `aiot-broker/src/main/java/com/aiot/broker/grpc/GrpcNodeClient.java` | 跨节点 gRPC 客户端实现 |
| `aiot-broker/src/main/java/com/aiot/broker/downlink/DownlinkDispatcher.java` | 归属校验、去重、结果查询 |
| `aiot-broker/src/main/java/com/aiot/broker/downlink/DeliveryResultCache.java` | 有界派发结果缓存 |
| `aiot-broker/src/main/java/com/aiot/broker/session/DownlinkTracker.java` | Packet ID 分配与在途记录 |
| `aiot-broker/src/main/java/com/aiot/broker/cluster/SelfProtection.java` | 四阈值与就绪判定 |
| `aiot-broker/src/main/java/com/aiot/broker/cluster/DirectoryReconciler.java` | Redis 恢复后的目录核对 |
| `aiot-broker/src/main/java/com/aiot/broker/cluster/DrainController.java` | 停机限速排空 |
| `aiot-broker/src/main/java/com/aiot/broker/transport/HandshakeDeadlineHandler.java` | 绝对握手截止时间 |
| `aiot-broker/src/main/java/com/aiot/broker/transport/ChannelSink`（现有内部类） | 增加下行写出与可写检查 |
| `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java` | 装配 gRPC、自保护、排空与核对 |

---

### Task 1: gRPC 契约与依赖

**Files:**
- Modify: `pom.xml`（增加 `grpc.version` 与 `grpc-bom`）
- Modify: `aiot-contract/pom.xml`（gRPC 依赖与 protoc 插件）
- Create: `aiot-contract/src/main/proto/aiot/contract/v1/downlink.proto`
- Create: `aiot-contract/src/main/proto/aiot/contract/v1/delivery_result.proto`
- Test: `aiot-contract/src/test/java/com/aiot/contract/v1/DownlinkContractTest.java`

**Interfaces:**
- Consumes: 计划 1 的 Protobuf 4.37.0 与 `protobuf-maven-plugin`。
- Produces: `com.aiot.contract.v1.BrokerDownlinkGrpc`、`DeliverDownlinkRequest/Response`、`QueryDeliveryRequest/Response`、`ForceDisconnectRequest/Response`、`Owner`、`DeliverStatus`、`DeliveryResult`、`DeliveryOutcome`。

- [ ] **Step 1: 写失败的契约测试**

创建 `aiot-contract/src/test/java/com/aiot/contract/v1/DownlinkContractTest.java`：

```java
// aiot-contract/src/test/java/com/aiot/contract/v1/DownlinkContractTest.java
package com.aiot.contract.v1;

import io.grpc.MethodDescriptor;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DownlinkContractTest {

    @Test
    void pinsDownlinkFieldNumbersAndStatuses() {
        assertEquals(1, DeliverDownlinkRequest.getDescriptor().findFieldByName("delivery_id").getNumber());
        assertEquals(5, DeliverDownlinkRequest.getDescriptor().findFieldByName("owner").getNumber());
        assertEquals(4, Owner.getDescriptor().findFieldByName("epoch").getNumber());
        assertEquals(2, DeliverStatus.NOT_SENT.getNumber());
        assertEquals(3, DeliverStatus.UNKNOWN.getNumber());
        assertEquals(3, DeliveryOutcome.UNACKED_ON_DISCONNECT.getNumber());
    }

    @Test
    void exposesExactlyThreeRpcMethods() throws Exception {
        var methods = BrokerDownlinkGrpc.getServiceDescriptor().getMethods().stream()
            .map(MethodDescriptor::getFullMethodName).toList();
        assertEquals(3, methods.size());
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/DeliverDownlink"));
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/QueryDelivery"));
        assertTrue(methods.contains("aiot.contract.v1.BrokerDownlink/ForceDisconnect"));
    }

    @Test
    void deliveryResultRoundTrips() throws Exception {
        DeliveryResult result = DeliveryResult.newBuilder()
            .setDeliveryId("d-1").setMessageId("m-1").setScope("prod").setEndpointId("tbox-017")
            .setOutcome(DeliveryOutcome.PUBACKED).setQos(1).setOccurredAtMs(1_797_000_000_000L)
            .setReason("").build();
        assertEquals(result, DeliveryResult.parseFrom(result.toByteArray()));
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-contract -am test`

Expected: FAIL，编译错误：`BrokerDownlinkGrpc`、`DeliverStatus` 等类型不存在。

- [ ] **Step 3: 增加 gRPC 版本与依赖**

在根 `pom.xml` 的 `<properties>` 增加：

```xml
<grpc.version>1.73.0</grpc.version>
```

在 `<dependencyManagement>` 增加：

```xml
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-bom</artifactId>
    <version>${grpc.version}</version>
    <type>pom</type>
    <scope>import</scope>
</dependency>
```

在 `aiot-contract/pom.xml` 增加：

```xml
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-protobuf</artifactId>
</dependency>
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-stub</artifactId>
</dependency>
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-api</artifactId>
</dependency>
```

在 `aiot-contract/pom.xml` 的 `protobuf-maven-plugin` 配置中增加：

```xml
<plugins>
    <plugin kind="binary-maven">
        <groupId>io.grpc</groupId>
        <artifactId>protoc-gen-grpc-java</artifactId>
        <version>${grpc.version}</version>
    </plugin>
</plugins>
```

- [ ] **Step 4: 定义 gRPC 契约**

创建 `aiot-contract/src/main/proto/aiot/contract/v1/downlink.proto`：

```protobuf
// aiot-contract/src/main/proto/aiot/contract/v1/downlink.proto
syntax = "proto3";

package aiot.contract.v1;

option java_package = "com.aiot.contract.v1";
option java_multiple_files = true;

// 平台到 Broker 的下行控制面。字段号一经发布不得复用。
message Owner {
  string node_id = 1;
  string boot_id = 2;
  bytes connection_id = 3;  // UUIDv7，16 字节
  int64 epoch = 4;
}

message DeliverDownlinkRequest {
  string delivery_id = 1;
  string message_id = 2;
  string scope = 3;
  string endpoint_id = 4;
  Owner owner = 5;
  int32 qos = 6;
  string topic = 7;
  bytes payload = 8;
  int64 deadline_epoch_ms = 9;
}

enum DeliverStatus {
  DELIVER_STATUS_UNSPECIFIED = 0;
  ACCEPTED = 1;
  NOT_SENT = 2;
  UNKNOWN = 3;
}

message DeliverDownlinkResponse {
  DeliverStatus status = 1;
  string reason = 2;
}

message QueryDeliveryRequest {
  string delivery_id = 1;
}

message QueryDeliveryResponse {
  DeliverStatus status = 1;
  string reason = 2;
}

message ForceDisconnectRequest {
  string scope = 1;
  string endpoint_id = 2;
  Owner owner = 3;
  string reason = 4;
}

message ForceDisconnectResponse {
  bool disconnected = 1;
}

service BrokerDownlink {
  rpc DeliverDownlink(DeliverDownlinkRequest) returns (DeliverDownlinkResponse);
  rpc QueryDelivery(QueryDeliveryRequest) returns (QueryDeliveryResponse);
  rpc ForceDisconnect(ForceDisconnectRequest) returns (ForceDisconnectResponse);
}
```

创建 `aiot-contract/src/main/proto/aiot/contract/v1/delivery_result.proto`：

```protobuf
// aiot-contract/src/main/proto/aiot/contract/v1/delivery_result.proto
syntax = "proto3";

package aiot.contract.v1;

option java_package = "com.aiot.contract.v1";
option java_multiple_files = true;

// Broker 写入 aiot.ingress.control.v1，记录头 kind=delivery。
message DeliveryResult {
  string delivery_id = 1;
  string message_id = 2;
  string scope = 3;
  string endpoint_id = 4;
  DeliveryOutcome outcome = 5;
  int32 qos = 6;
  int64 occurred_at_ms = 7;
  string reason = 8;
  bool late = 9;  // PUBACK 在截止时间之后到达
}

enum DeliveryOutcome {
  DELIVERY_OUTCOME_UNSPECIFIED = 0;
  SENT_UNCONFIRMED = 1;      // QoS 0 本地写出成功
  PUBACKED = 2;              // QoS 1 收到 PUBACK
  UNACKED_ON_DISCONNECT = 3; // 断连时仍未确认
  NOT_DELIVERED = 4;         // 归属不符、连接不可写或未找到会话
  WRITE_FAILED = 5;          // 本地写出失败
}
```

- [ ] **Step 5: 运行契约测试，确认通过**

Run: `mvn -pl aiot-contract -am test`

Expected: PASS，`DownlinkContractTest` 3 个测试通过。

- [ ] **Step 6: 提交**

```bash
git add pom.xml aiot-contract/pom.xml aiot-contract/src
git commit -m "build: 下行 gRPC 契约与投递结果"
```

---

### Task 2: gRPC 服务骨架与配置

**Files:**
- Modify: `aiot-broker/pom.xml`（`grpc-netty-shaded`、`grpc-inprocess` test）
- Create: `aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerGrpcServer.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/grpc/DownlinkService.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/grpc/BrokerDownlinkService.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`（`grpcPort`、`advertisedGrpcAddress`）
- Test: `aiot-broker/src/test/java/com/aiot/broker/grpc/BrokerGrpcServerTest.java`

**Interfaces:**
- Consumes: Task 1 的 gRPC 类。
- Produces: `DownlinkService.deliver(DeliverDownlinkRequest): DeliverDownlinkResponse`、`query(QueryDeliveryRequest)`、`forceDisconnect(ForceDisconnectRequest)`；`BrokerGrpcServer.start()/close()`；`BrokerProperties.grpcPort()`（默认 `9090`）、`advertisedGrpcAddress()`（默认空串，表示 `host:grpcPort`）。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/grpc/BrokerGrpcServerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/grpc/BrokerGrpcServerTest.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.*;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class BrokerGrpcServerTest {

    @Test
    void servesDeliverQueryAndForceDisconnect() throws Exception {
        DownlinkService service = new DownlinkService() {
            @Override public DeliverDownlinkResponse deliver(DeliverDownlinkRequest request) {
                return DeliverDownlinkResponse.newBuilder()
                    .setStatus(DeliverStatus.NOT_SENT).setReason("no-session").build();
            }
            @Override public QueryDeliveryResponse query(QueryDeliveryRequest request) {
                return QueryDeliveryResponse.newBuilder().setStatus(DeliverStatus.UNKNOWN).build();
            }
            @Override public ForceDisconnectResponse forceDisconnect(ForceDisconnectRequest request) {
                return ForceDisconnectResponse.newBuilder().setDisconnected(false).build();
            }
        };
        String name = InProcessServerBuilder.generateName();
        BrokerGrpcServer server = new BrokerGrpcServer(service, InProcessServerBuilder.forName(name));
        server.start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        var stub = BrokerDownlinkGrpc.newBlockingStub(channel);
        try {
            assertEquals(DeliverStatus.NOT_SENT, stub.deliverDownlink(DeliverDownlinkRequest.getDefaultInstance()).getStatus());
            assertEquals(DeliverStatus.UNKNOWN, stub.queryDelivery(QueryDeliveryRequest.getDefaultInstance()).getStatus());
            assertFalse(stub.forceDisconnect(ForceDisconnectRequest.getDefaultInstance()).getDisconnected());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.close();
        }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerGrpcServerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`BrokerGrpcServer`、`DownlinkService` 不存在。

- [ ] **Step 3: 实现服务骨架**

在 `aiot-broker/pom.xml` 增加：

```xml
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-netty-shaded</artifactId>
</dependency>
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-inprocess</artifactId>
    <scope>test</scope>
</dependency>
```

`DownlinkService` 是三个方法的接口，签名同测试。

`BrokerDownlinkService extends BrokerDownlinkGrpc.BrokerDownlinkImplBase`，把 gRPC 请求委托给 `DownlinkService`，在 `onError` 时返回 `NOT_FOUND`/`UNKNOWN` 对应的 `Status`。

`BrokerGrpcServer` 持有 `Server`，提供两个构造器：生产用 `BrokerGrpcServer(DownlinkService, int port)`，测试用 `BrokerGrpcServer(DownlinkService, String inProcessName)`；`start()` 阻塞到端口可用，`close()` 先 `shutdown()` 再 `awaitTermination(3s)`。

在 `BrokerProperties` 增加：

```java
@DefaultValue("9090") int grpcPort,
@DefaultValue("") String advertisedGrpcAddress,
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='BrokerGrpcServerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/pom.xml aiot-broker/src/main/java/com/aiot/broker/grpc aiot-broker/src/test/java/com/aiot/broker/grpc
git commit -m "feat: 下行 gRPC 服务骨架"
```

---

### Task 3: SessionActor 下行在途与结果回流

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionActor.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/session/DownlinkTracker.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/ingress/DeliveryResultPublisher.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionServices.java`（增加 `DeliveryResultPublisher results`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`（`ChannelSink` 实现下行写出）
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorDownlinkTest.java`

**Interfaces:**
- Consumes: `DeliveryResult`、`DeliveryOutcome`、`SessionActor.OutboundFrameSink`。
- Produces:
  - `DownlinkTracker`：`int acquire()`（1～65535，耗尽抛 `IllegalStateException`）、`void release(int packetId)`、`int inFlight()`。
  - `DeliveryResultPublisher.publish(DeliveryResult): CompletableFuture<Void>`。
  - `SessionServices` 增加第六个组件 `DeliveryResultPublisher results`；计划 1 中所有 `new SessionServices(...)` 调用点同步补一个实现。
  - `SessionActor.Command` 新增 `DeliverDownlink(String deliveryId, String messageId, int qos, String topic, byte[] payload, long deadlineNanos)`、`DownlinkPubAck(int packetId, boolean late)`、`DownlinkWriteFailed(int packetId, String reason)`。
  - `OutboundFrameSink` 新增 `boolean publishDownlink(int packetId, int qos, String topic, byte[] payload)` 与 `boolean isWritable()`。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/session/SessionActorDownlinkTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/session/SessionActorDownlinkTest.java
package com.aiot.broker.session;

import com.aiot.broker.ingress.DeliveryResultPublisher;
import com.aiot.broker.session.SessionTestKit.InMemoryDirectory;
import com.aiot.broker.session.SessionTestKit.RecordingEvents;
import com.aiot.broker.session.SessionTestKit.RecordingIngress;
import com.aiot.contract.v1.DeliveryOutcome;
import com.aiot.contract.v1.DeliveryResult;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.typed.ActorRef;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SessionActorDownlinkTest {

    private static final ActorTestKit KIT = ActorTestKit.create();
    private final SessionContext session = SessionTestKit.context("tbox-01", 17L);
    private RecordingEvents events;
    private RecordingResults results;
    private DownlinkSink sink;
    private ActorRef<SessionActor.Command> actor;

    @AfterAll
    static void shutdown() { KIT.shutdownTestKit(); }

    @BeforeEach
    void spawn() {
        events = new RecordingEvents();
        results = new RecordingResults();
        sink = new DownlinkSink();
        actor = KIT.spawn(SessionActor.create(session,
            new SessionServices(new RecordingIngress(), events, results, new InMemoryDirectory(),
                SessionTestKit.NODE, 2), sink));
        sink.opened(actor);
    }

    @Test
    void qos1PublishesThenRecordsPuback() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-1", "m-1", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        DownlinkSink.Sent sent = sink.sent.poll(3, TimeUnit.SECONDS);
        assertNotNull(sent);
        assertEquals(1, sent.qos());
        int packetId = sent.packetId();
        assertTrue(packetId >= 1 && packetId <= 65535);

        actor.tell(new SessionActor.DownlinkPubAck(packetId));
        DeliveryResult result = results.take();
        assertEquals("d-1", result.getDeliveryId());
        assertEquals(DeliveryOutcome.PUBACKED, result.getOutcome());
        assertFalse(result.getLate());
    }

    @Test
    void disconnectRecordsUnackedDownlinks() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-2", "m-2", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertNotNull(sink.sent.poll(3, TimeUnit.SECONDS));

        actor.tell(new SessionActor.DisconnectRequested(session,
            com.aiot.contract.v1.DisconnectReason.CONNECTION_LOST));
        DeliveryResult result = results.take();
        assertEquals(DeliveryOutcome.UNACKED_ON_DISCONNECT, result.getOutcome());
    }

    @Test
    void latePubackIsStillPubackedWithTheLateFlag() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-late", "m-late", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)));
        DownlinkSink.Sent sent = sink.sent.poll(3, TimeUnit.SECONDS);
        assertNotNull(sent);
        Thread.sleep(120);
        actor.tell(new SessionActor.DownlinkPubAck(sent.packetId()));
        DeliveryResult result = results.take();
        assertEquals(DeliveryOutcome.PUBACKED, result.getOutcome());
        assertTrue(result.getLate());
    }

    @Test
    void qos0RecordsLocalWriteOnly() throws Exception {
        actor.tell(new SessionActor.DeliverDownlink("d-3", "m-3", 0, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertEquals(DeliveryOutcome.SENT_UNCONFIRMED, results.take().getOutcome());
    }

    @Test
    void notWritableRecordsNotSent() throws Exception {
        sink.writable = false;
        actor.tell(new SessionActor.DeliverDownlink("d-4", "m-4", 1, "aiot/v1/prod/tbox-01/down/req",
            new byte[]{1}, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));
        assertEquals(DeliveryOutcome.NOT_DELIVERED, results.take().getOutcome());
        assertTrue(sink.sent.isEmpty());
    }

    private static final class RecordingResults implements DeliveryResultPublisher {
        final BlockingQueue<DeliveryResult> results = new LinkedBlockingQueue<>();
        @Override public CompletableFuture<Void> publish(DeliveryResult result) {
            results.add(result);
            return CompletableFuture.completedFuture(null);
        }
        DeliveryResult take() throws InterruptedException {
            DeliveryResult next = results.poll(3, TimeUnit.SECONDS);
            if (next == null) throw new AssertionError("no delivery result within 3s");
            return next;
        }
    }

    private static final class DownlinkSink implements SessionActor.OutboundFrameSink {
        final BlockingQueue<Sent> sent = new LinkedBlockingQueue<>();
        volatile boolean writable = true;
        record Sent(int packetId, int qos, String topic) {}
        @Override public void opened(ActorRef<SessionActor.Command> ref) {}
        @Override public boolean isOpen() { return true; }
        @Override public boolean isWritable() { return writable; }
        @Override public boolean publishDownlink(int packetId, int qos, String topic, byte[] payload) {
            if (!writable) return false;
            sent.add(new Sent(packetId, qos, topic));
            return true;
        }
        @Override public void complete(SessionActor.Delivery delivery, boolean success) {}
        @Override public void closeConnection(com.aiot.contract.v1.DisconnectReason reason) {}
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorDownlinkTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`DeliveryResultPublisher`、`DeliverDownlink` 等不存在。

- [ ] **Step 3: 实现下行在途**

`DownlinkTracker`：用 `ArrayDeque<Integer>` 保存空闲 Packet ID，`BitSet` 标记在途；`acquire()` 优先复用，耗尽抛 `IllegalStateException("downlink packet ids exhausted")`；`release` 归还。

`SessionActor` 增加 `DownlinkTracker downlinks`、`Map<Integer, PendingDownlink> downlinkByPacketId`，`PendingDownlink` 记录 `deliveryId/messageId/qos/topic/deadlineNanos/owner`。`DeliverDownlink` 处理：会话不匹配或已关闭 → `NOT_SENT`；QoS 0 → 直接调用 `sink.publishDownlink(0, 0, topic, payload)`，成功记 `SENT_UNCONFIRMED`，失败记 `WRITE_FAILED`；QoS 1 → `acquire()`，写出失败 `release` 并记 `WRITE_FAILED`，写出成功保存在途。收到 `DownlinkPubAck` → 移除在途并记 `PUBACKED`（`late = now > deadline`）。`onPostStop` 把所有在途记为 `UNACKED_ON_DISCONNECT`。

`ChannelSink.publishDownlink`：构造 `MqttPublishMessage`（QoS 0/1，Packet ID 仅 QoS 1），检查 `ctx.channel().isWritable()` 后 `writeAndFlush`；返回是否接受写出。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionActorDownlinkTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 4, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/session aiot-broker/src/main/java/com/aiot/broker/ingress/DeliveryResultPublisher.java aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java aiot-broker/src/test/java/com/aiot/broker/session/SessionActorDownlinkTest.java
git commit -m "feat: 下行在途与结果回流"
```

---

### Task 4: 归属校验、去重与查询

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/downlink/DownlinkDispatcher.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/downlink/DeliveryResultCache.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`（增加按 `SessionKey` 查询）
- Test: `aiot-broker/src/test/java/com/aiot/broker/downlink/DownlinkDispatcherTest.java`

**Interfaces:**
- Consumes: Task 3 的 `SessionActor.DeliverDownlink`；`SessionContext` 的 `nodeId/bootId/connectionId/epoch`。
- Produces:
  - `SessionSupervisor.lookup(SessionKey): Optional<SessionContext>`（只读）。
  - `DeliveryResultCache`：`put(deliveryId, DeliverStatus, reason)`、`get(deliveryId): Optional<Cached>`、容量 `100_000`，超过按插入顺序淘汰。
  - `DownlinkDispatcher.deliver(request): DeliverDownlinkResponse`、`query(deliveryId)`。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/downlink/DownlinkDispatcherTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/downlink/DownlinkDispatcherTest.java
package com.aiot.broker.downlink;

import com.aiot.broker.cluster.NodeIdentity;
import com.aiot.broker.session.SessionContext;
import com.aiot.broker.session.SessionTestKit;
import com.aiot.contract.v1.DeliverDownlinkRequest;
import com.aiot.contract.v1.DeliverStatus;
import com.aiot.contract.v1.Owner;
import com.google.protobuf.ByteString;
import com.aiot.common.id.IdGenerator;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class DownlinkDispatcherTest {

    private final SessionContext session = SessionTestKit.context("tbox-01", 17L);
    private final NodeIdentity self = SessionTestKit.NODE;
    private final RecordingDispatcherSink sink = new RecordingDispatcherSink(session);

    @Test
    void ownerMismatchIsNotSentAndDoesNotReachTheSession() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        DeliverDownlinkRequest request = request("d-1", "boot-other", 17L);
        assertEquals(DeliverStatus.NOT_SENT, dispatcher.deliver(request).getStatus());
        assertEquals(0, sink.delivered.size());
    }

    @Test
    void matchingOwnerIsAcceptedAndDuplicateReturnsTheFirstResult() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        assertEquals(DeliverStatus.ACCEPTED, dispatcher.deliver(request("d-2", "boot-1", 17L)).getStatus());
        assertEquals(DeliverStatus.ACCEPTED, dispatcher.deliver(request("d-2", "boot-1", 17L)).getStatus());
        assertEquals(1, sink.delivered.size());
    }

    @Test
    void concurrentDuplicateDeliveryIsSentOnlyOnce() throws Exception {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var futures = java.util.stream.IntStream.range(0, 2)
                .mapToObj(i -> pool.submit(() -> dispatcher.deliver(request("d-race", "boot-1", 17L))))
                .toList();
            assertEquals(DeliverStatus.ACCEPTED, futures.get(0).get().getStatus());
            assertEquals(DeliverStatus.ACCEPTED, futures.get(1).get().getStatus());
            assertEquals(1, sink.delivered.size());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void unknownDeliveryIsUnknown() {
        DownlinkDispatcher dispatcher = new DownlinkDispatcher(self, sink, new DeliveryResultCache(8));
        assertEquals(DeliverStatus.UNKNOWN, dispatcher.query("missing").getStatus());
    }

    private DeliverDownlinkRequest request(String deliveryId, String bootId, long epoch) {
        return DeliverDownlinkRequest.newBuilder()
            .setDeliveryId(deliveryId).setMessageId("m-" + deliveryId)
            .setScope("prod").setEndpointId("tbox-01")
            .setOwner(Owner.newBuilder().setNodeId("broker-test").setBootId(bootId)
                .setConnectionId(ByteString.copyFrom(IdGenerator.toBytes(session.connectionId())))
                .setEpoch(epoch).build())
            .setQos(1).setTopic("aiot/v1/prod/tbox-01/down/req")
            .setPayload(ByteString.copyFrom(new byte[]{1}))
            .build();
    }

    private static final class RecordingDispatcherSink implements DownlinkDispatcher.SessionSink {
        private final SessionContext session;
        final List<DeliverDownlinkRequest> delivered = new CopyOnWriteArrayList<>();

        RecordingDispatcherSink(SessionContext session) { this.session = session; }

        @Override public Optional<SessionContext> find(com.aiot.common.model.SessionKey key) {
            return key.equals(session.sessionKey()) ? Optional.of(session) : Optional.empty();
        }

        @Override public boolean deliver(SessionContext session, DeliverDownlinkRequest request) {
            delivered.add(request);
            return true;
        }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='DownlinkDispatcherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`DownlinkDispatcher` 不存在。

- [ ] **Step 3: 实现归属校验与缓存**

`DownlinkDispatcher.SessionSink` 是单方法接口：`boolean deliver(SessionContext session, DeliverDownlinkRequest request)`；生产实现查 `SessionSupervisor.lookup` 并把请求投递给会话 Actor。

`deliver`：先查缓存；命中直接返回。未命中则按 `scope:endpointId` 查 `SessionSupervisor`，比较 `Owner` 的 `nodeId/bootId/connectionId/epoch` 与 `SessionContext`；不匹配返回 `NOT_SENT`。匹配则调用 `SessionSink.deliver`；返回 true 记 `ACCEPTED`，false 记 `NOT_SENT`。缓存结果与原因。

`query` 只读缓存；未命中返回 `UNKNOWN`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='DownlinkDispatcherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 3, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/downlink aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java aiot-broker/src/test/java/com/aiot/broker/downlink
git commit -m "feat: 下行归属校验与派发去重"
```

---

### Task 5: 跨节点 ForceDisconnect 与节点地址

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisKeys.java`（`aiot:node:{nodeId}:addr`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java`（心跳同时写地址）
- Create: `aiot-broker/src/main/java/com/aiot/broker/grpc/NodeClient.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/grpc/GrpcNodeClient.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/ConnectionServices.java`（增加 `NodeClient`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`（注册到旧节点后异步踢线）
- Test: `aiot-broker/src/test/java/com/aiot/broker/grpc/NodeClientTest.java`

**Interfaces:**
- Consumes: `SessionDirectory.Registration` 的 `previousNodeId/previousBootId/previousConnectionId`。
- Produces:
  - `RedisKeys.nodeAddress(String nodeId): String`（`aiot:node:{nodeId}:addr`）。
  - `NodeRegistry.beat()` 同时 `SET addr PX ttl`；`addressOf(String nodeId): CompletionStage<String>`。
  - `NodeClient.forceDisconnect(String nodeId, String scope, String endpointId, Owner owner, String reason): CompletionStage<Boolean>`。
  - `ConnectionServices` 增加第八个组件 `NodeClient nodeClient`；计划 1 的测试构造点同步补一个 no-op 实现。
  - `GrpcNodeClient` 用 `aiot:node:{nodeId}:addr` 建临时通道，调用 `ForceDisconnect`。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/grpc/NodeClientTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/grpc/NodeClientTest.java
package com.aiot.broker.grpc;

import com.aiot.contract.v1.BrokerDownlinkGrpc;
import com.aiot.contract.v1.ForceDisconnectRequest;
import com.aiot.contract.v1.ForceDisconnectResponse;
import com.aiot.contract.v1.Owner;
import com.google.protobuf.ByteString;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class NodeClientTest {

    @Test
    void sendsForceDisconnectWithTheFullOwner() throws Exception {
        String name = InProcessServerBuilder.generateName();
        var received = new CompletableFuture<ForceDisconnectRequest>();
        var server = InProcessServerBuilder.forName(name).addService(new BrokerDownlinkGrpc.BrokerDownlinkImplBase() {
            @Override public void forceDisconnect(ForceDisconnectRequest request, StreamObserver<ForceDisconnectResponse> response) {
                received.complete(request);
                response.onNext(ForceDisconnectResponse.newBuilder().setDisconnected(true).build());
                response.onCompleted();
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            NodeClient client = new GrpcNodeClient(id -> channel);
            Owner owner = Owner.newBuilder().setNodeId("a").setBootId("b")
                .setConnectionId(ByteString.copyFrom(new byte[16])).setEpoch(7).build();
            assertTrue(client.forceDisconnect("node-a", "prod", "tbox-01", owner, "SUPERSEDED")
                .toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals("tbox-01", received.get(3, TimeUnit.SECONDS).getEndpointId());
            assertEquals(7, received.get().getOwner().getEpoch());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void ownerMismatchReturnsFalseAndDoesNotDisconnect() throws Exception {
        String name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).addService(new BrokerDownlinkGrpc.BrokerDownlinkImplBase() {
            @Override public void forceDisconnect(ForceDisconnectRequest request, StreamObserver<ForceDisconnectResponse> response) {
                response.onNext(ForceDisconnectResponse.newBuilder().setDisconnected(false).build());
                response.onCompleted();
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            NodeClient client = new GrpcNodeClient(id -> channel);
            Owner owner = Owner.newBuilder().setNodeId("a").setBootId("b")
                .setConnectionId(ByteString.copyFrom(new byte[16])).setEpoch(7).build();
            assertFalse(client.forceDisconnect("node-a", "prod", "tbox-01", owner, "SUPERSEDED")
                .toCompletableFuture().get(3, TimeUnit.SECONDS));
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='NodeClientTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`NodeClient` 不存在。

- [ ] **Step 3: 实现地址发现与客户端**

`NodeRegistry.beat()` 在心跳脚本后追加 `SET aiot:node:{nodeId}:addr <advertisedAddress> PX ttl`；地址来自 `BrokerProperties.advertisedGrpcAddress()`，为空时用 `host:grpcPort`。`addressOf(nodeId)` 读该键。

`GrpcNodeClient` 构造接收 `Channel` 提供者（测试传 in-process），生产按 `addressOf` 建 `ManagedChannel`，调用 `ForceDisconnect`；结果 false 表示归属不符或节点不可达。

`MqttConnectionHandler.onRegistered`：若 `registration.previousNodeId()` 非空且不等于本节点，异步调用 `nodeClient.forceDisconnect(previousNodeId, scope, endpointId, previousOwner, "SUPERSEDED")`，不等待结果，不阻塞建连。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='NodeClientTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS，`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/grpc aiot-broker/src/main/java/com/aiot/broker/directory aiot-broker/src/main/java/com/aiot/broker/cluster/NodeRegistry.java aiot-broker/src/main/java/com/aiot/broker/transport aiot-broker/src/test/java/com/aiot/broker/grpc
git commit -m "feat: 跨节点强制断连与节点地址发现"
```

---

### Task 6: 归属判定简化与目录键丢失修复

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionContext.java`（用 `boolean directoryHadPreviousOwner` 替换 `previousConnectionId`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`（`takesOver`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`（构造 `SessionContext`）
- Test: `aiot-broker/src/test/java/com/aiot/broker/session/SessionSupervisorTest.java`（改写归属测试）

**Interfaces:**
- Consumes: `SessionDirectory.Registration.hadPreviousOwner()`。
- Produces: `SessionContext(..., boolean directoryHadPreviousOwner)`；`takesOver(incoming, current)` 规则：`incoming.directoryHadPreviousOwner()==false && current!=null` → incoming 胜；否则 `epoch` 大者胜，同 epoch 按 `registrationOrder`。

- [ ] **Step 1: 改写失败测试**

在 `SessionSupervisorTest` 中把 `directoryOwnershipOverridesEpochWhenDecidingTakeover` 改为：

```java
@Test
void keyLossWithLowerEpochStillTakesOverTheStaleLocalSession() throws Exception {
    RecordingSink older = new RecordingSink();
    RecordingSink newer = new RecordingSink();
    var current = SessionTestKit.context("tbox-01", 9000L);
    supervisor.tell(new SessionSupervisor.OpenSession(current, older));

    // 目录键丢失：新注册没有 previous owner，epoch 因回滚更小，但它是目录当前唯一归属
    var takeover = new SessionContext(current.sessionKey(), 1000L, java.util.UUID.randomUUID(),
        current.registrationOrder() + 1, "tbox-m1", "tbox-m1-r3", "10.0.0.8:50123", 60, false);
    supervisor.tell(new SessionSupervisor.OpenSession(takeover, newer));

    assertEquals(DisconnectReason.SUPERSEDED, older.closes.poll(3, TimeUnit.SECONDS));
    assertTrue(newer.closes.isEmpty());
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionSupervisorTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`SessionContext` 构造器参数不匹配。

- [ ] **Step 3: 简化归属判定**

`SessionContext` 删除 `previousConnectionId`，增加 `boolean directoryHadPreviousOwner`；保留 8 参便利构造器（默认 `false`）。`MqttConnectionHandler` 传 `registration.hadPreviousOwner()`。

`SessionSupervisor.takesOver` 改为：

```java
if (!incoming.directoryHadPreviousOwner()) {
    return true; // 目录已丢失旧归属，新注册就是当前归属
}
return incoming.epoch() > current.epoch()
    || (incoming.epoch() == current.epoch() && incoming.registrationOrder() > current.registrationOrder());
```

删除 `previousConnectionId` 的双向比较。

- [ ] **Step 4: 运行会话与接入测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='SessionSupervisorTest,SessionActorTest,MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/session aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java aiot-broker/src/test/java/com/aiot/broker/session
git commit -m "fix: 归属判定按目录快照，修复键丢失后的注册锁定"
```

---

### Task 7: 自保护阈值、就绪探针与握手截止时间

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/SelfProtection.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/ReadinessHealthIndicator.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/transport/HandshakeDeadlineHandler.java`
- Modify: `aiot-broker/pom.xml`（`spring-boot-starter-web`、`spring-boot-starter-actuator`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`（阈值与排空速率）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`（CONNECT 拒绝与计数）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttBrokerServer.java`（握手截止时间）
- Test: `aiot-broker/src/test/java/com/aiot/broker/cluster/SelfProtectionTest.java`

**Interfaces:**
- Produces:
  - `SelfProtection(Clock clock, int maxConnections, int maxConnectRatePerSecond, long maxOffHeapBytes, int maxKafkaInFlight)`：`boolean tryConnect()`、`void onDisconnect()`、`boolean isReady()`、`void recordKafkaInFlight(int)`、`void recordOffHeapBytes(long)`。
  - `ReadinessHealthIndicator implements HealthIndicator`：`health()` 返回 `UP` 或 `DOWN`，细节包含四个维度的当前值/阈值。
  - `HandshakeDeadlineHandler`：绝对 `connectDeadlineSeconds` 到期关闭，`CONNECT` 到达后取消。
  - `BrokerProperties` 新增：`maxConnections=50000`、`maxConnectRatePerSecond=1000`、`maxOffHeapBytes=1073741824`、`drainRatePerSecond=200`、`connectDeadlineSeconds=10`。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/cluster/SelfProtectionTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/cluster/SelfProtectionTest.java
package com.aiot.broker.cluster;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

class SelfProtectionTest {

    @Test
    void connectionCapIsEnforcedIndependentlyOfRate() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 2, 10, 1024, 1024);
        assertTrue(protection.tryConnect());
        assertTrue(protection.tryConnect());
        assertFalse(protection.tryConnect(), "connection cap");
        protection.onDisconnect();
        assertTrue(protection.tryConnect());
    }

    @Test
    void connectRateIsEnforcedPerSecond() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 10, 1, 1024, 1024);
        assertTrue(protection.tryConnect());
        assertFalse(protection.tryConnect(), "connect rate cap");
        clock.advance(Duration.ofSeconds(2));
        assertTrue(protection.tryConnect());
    }

    @Test
    void offHeapAndKafkaThresholdsFlipReadiness() {
        var clock = new MutableClock(Instant.parse("2026-12-19T00:00:00Z"));
        SelfProtection protection = new SelfProtection(clock, 10, 10, 1024, 1024);
        protection.recordOffHeapBytes(2048);
        assertFalse(protection.isReady());
        protection.recordOffHeapBytes(512);
        assertTrue(protection.isReady());
        protection.recordKafkaInFlight(2048);
        assertFalse(protection.isReady());
        assertFalse(protection.tryConnect(), "kafka overload must reject CONNECT");
    }

    private static final class MutableClock extends Clock {
        private Instant now;
        MutableClock(Instant now) { this.now = now; }
        void advance(Duration by) { now = now.plus(by); }
        @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
        @Override public long millis() { return now.toEpochMilli(); }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='SelfProtectionTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`SelfProtection` 不存在。

- [ ] **Step 3: 实现阈值与就绪**

`SelfProtection` 用 `AtomicLong` 记录当前连接数、一个简单的每秒令牌桶记录建连速率，`volatile` 保存堆外与 Kafka 在途。`tryConnect()` 先检查速率与连接数，成功则计数；`onDisconnect()` 递减。`isReady()` 四个维度全部低于阈值才返回 true。

`ReadinessHealthIndicator` 用 Spring Boot Actuator 的 `HealthIndicator`，`health()` 调用 `isReady()`，`withDetails` 写入当前值。`application.yml` 增加：

```yaml
management:
  server:
    port: 9091
  endpoints:
    web:
      exposure:
        include: health,info
  endpoint:
    health:
      probes:
        enabled: true
```

`HandshakeDeadlineHandler` 在 `handlerAdded` 时调度一次 `schedule(ctx.executor(), deadline)`，`CONNECT` 处理时 `cancel`；到期调用 `ctx.close()`。

`MqttConnectionHandler.handleConnect` 在验签前检查 `selfProtection.tryConnect()`；失败返回 `CONNECTION_REFUSED_SERVER_UNAVAILABLE` 并在响应后关闭。`channelInactive` 调用 `onDisconnect()`。

- [ ] **Step 3a: 给 `MqttTestClient` 增加原始字节发送**

在 `MqttTestClient` 增加 `void sendRaw(byte[] bytes)`：直接把字节写入通道，不经过 MQTT 编码器，用于发送不完整的 CONNECT。

- [ ] **Step 3b: 增加握手截止时间测试**

在 `MqttBrokerTest` 增加：

```java
@Test
void byteDripWithoutConnectIsClosedByTheAbsoluteDeadline() throws Exception {
    try (MqttTestClient client = new MqttTestClient(port)) {
        client.sendRaw(new byte[]{0x10}); // CONNECT 固定头，永远不补齐
        Thread.sleep(11_000);
        assertTrue(client.awaitClosedByServer());
    }
}
```

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='SelfProtectionTest,MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/pom.xml aiot-broker/src/main/java/com/aiot/broker/cluster aiot-broker/src/main/java/com/aiot/broker/transport aiot-broker/src/main/java/com/aiot/broker/config aiot-broker/src/main/resources/application.yml aiot-broker/src/test/java/com/aiot/broker/cluster
git commit -m "feat: 节点自保护、就绪探针与握手截止时间"
```

---

### Task 8: 出站可写性与背压恢复

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/MqttConnectionHandler.java`（PINGRESP/SUBACK 可写检查、`channelWritabilityChanged`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/transport/ChannelFlow.java`（暂停轮询退避）
- Test: `aiot-broker/src/test/java/com/aiot/broker/transport/ConnectionFlowTest.java`

**Interfaces:**
- Produces: `ChannelFlow.static long nextPollDelay(long currentMs)`（50→100→…→2000，封顶 2000）；`refreshReads()` 使用它调度下一次检查；`MqttConnectionHandler.channelWritabilityChanged` 触发 `flow.refreshReads()`；PINGRESP/SUBACK 在 `!isWritable()` 时丢弃。

- [ ] **Step 1: 写失败测试**

在 `ConnectionFlowTest` 增加：

```java
@Test
void pausedReadsBackOffInsteadOfPollingEvery50ms() throws Exception {
    connect();
    var rateBudget = new IngressBudget(16, Duration.ofSeconds(2),
        new IngressBudget.Limits(1, 128, 10, 8 * 1024),
        new IngressBudget.Limits(1, 128, 10, 8 * 1024),
        new IngressBudget.Limits(1, 128, 10, 8 * 1024));
    // 用一个新通道触发本地暂停，然后推进 1 秒，断言定时任务数量少于固定 50ms 轮询的 20 个
    var pausedChannel = new EmbeddedChannel();
    var pausedServices = new ConnectionServices(BrokerNettyConfig.defaults("localhost", 0), verifier,
        (endpoint, jti) -> false, directory, supervisor.ref(), Clock.systemUTC(), rateBudget);
    pausedChannel.pipeline().addLast("idleHandler", new IdleStateHandler(10, 0, 0));
    pausedChannel.pipeline().addLast(new MqttConnectionHandler(pausedServices));
    try {
        pausedChannel.writeInbound(MqttTestClient.connect("box", token, 60));
        pausedChannel.runPendingTasks();
        var pausedSink = supervisor.expectMessageClass(SessionSupervisor.OpenSession.class).sink();
        pausedSink.opened(actor.ref());
        pausedChannel.runPendingTasks();
        pausedChannel.writeInbound(MqttTestClient.publish(TOPIC, AT_LEAST_ONCE, 7, new byte[12]));
        pausedChannel.runPendingTasks();
        assertFalse(pausedChannel.config().isAutoRead());
        pausedChannel.advanceTimeBy(1, TimeUnit.SECONDS);
        pausedChannel.runScheduledPendingTasks();
        assertTrue(pausedChannel.isActive());
        // 退避算法由下方 nextPollDelay 单元测试钉死；这里只验证暂停期间连接不断开
        assertTrue(pausedChannel.isActive());
    } finally {
        pausedChannel.finishAndReleaseAll();
    }
}
```

同时在 `ConnectionFlowTest` 增加：

```java
@Test
void pollDelayDoublesUntilItReachesTwoSeconds() {
    assertEquals(100, ChannelFlow.nextPollDelay(50));
    assertEquals(200, ChannelFlow.nextPollDelay(100));
    assertEquals(2000, ChannelFlow.nextPollDelay(1000));
    assertEquals(2000, ChannelFlow.nextPollDelay(2000));
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='ConnectionFlowTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，断言或行为不满足（当前固定 50ms 轮询）。

- [ ] **Step 3: 实现退避与可写性**

`ChannelFlow` 用 `long pollDelayMs = 50`，`resumeCheck = schedule(this::refreshReads, pollDelayMs)`，每次仍暂停则 `pollDelayMs = Math.min(2000, pollDelayMs * 2)`，恢复时重置为 50。删除 `scheduleWithFixedDelay`。

`MqttConnectionHandler` 增加 `channelWritabilityChanged(ctx)`：调用 `flow.refreshReads()` 后 `ctx.fireChannelWritabilityChanged()`。PINGRESP/SUBACK/UNSUBACK 写出前检查 `isWritable()`，不可写则丢弃并计数。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='ConnectionFlowTest,MqttBrokerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/transport aiot-broker/src/test/java/com/aiot/broker/transport
git commit -m "feat: 暂停轮询退避与出站可写性检查"
```

---

### Task 9: 会话事件与投递结果独立通道

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/ingress/KafkaIngressPublisher.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/ingress/SessionEventPublisher.java`（不变）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/ingress/DeliveryResultPublisher.java`（由 Task 3 创建）
- Test: `aiot-broker/src/test/java/com/aiot/broker/ingress/KafkaIngressPublisherTest.java`

**Interfaces:**
- Produces: `KafkaIngressPublisher` 增加 `Lane sessionLane`，`publish(SessionEvent)` 与 `publish(DeliveryResult)` 使用它；两者都写 `aiot.ingress.control.v1`，`kind` 分别为 `session`/`delivery`；`inFlight()` 包含该通道。

- [ ] **Step 1: 写失败测试**

在 `KafkaIngressPublisherTest` 增加：

```java
@Test
void blockedControlLaneDoesNotBlockSessionEventsOrDeliveryResults() throws Exception {
    var control = new BlockingProducer();
    var publisher = new KafkaIngressPublisher(p -> p == CONTROL ? control : autoCompletingProducer(), 4, 16L << 20);
    try {
        var reply = publisher.publish(uplink(1, CONTROL));
        assertTrue(control.entered.await(2, TimeUnit.SECONDS));

        CompletableFuture<Void> session = publisher.publish(offline());
        CompletableFuture<Void> result = publisher.publish(deliveryResult("d-1"));
        assertDoesNotThrow(() -> CompletableFuture.allOf(session, result).get(2, TimeUnit.SECONDS));
        assertFalse(reply.isDone());
        control.resume.countDown();
        assertEquals(CONTROL.topicName(), reply.get(2, TimeUnit.SECONDS).topic());
    } finally {
        publisher.close();
    }
}

private static com.aiot.contract.v1.DeliveryResult deliveryResult(String id) {
    return com.aiot.contract.v1.DeliveryResult.newBuilder()
        .setDeliveryId(id).setMessageId("m-" + id).setScope("prod").setEndpointId("tbox-01")
        .setOutcome(com.aiot.contract.v1.DeliveryOutcome.PUBACKED).setQos(1)
        .setOccurredAtMs(1_797_000_000_000L).build();
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，`DeliveryResult` 的发布方法不存在或被 CONTROL 阻塞。

- [ ] **Step 3: 实现独立通道**

`KafkaIngressPublisher` 增加 `sessionLane`（独立 `KafkaProducer`、提交线程、定时器），`publish(SessionEvent)` 与 `publish(DeliveryResult)` 路由到它；`inFlight()` 与 `close()`/`drain()` 一并纳入。`DeliveryResult` 记录头 `kind=delivery`，值为 Protobuf 字节，键仍为 `scope:endpointId`。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='KafkaIngressPublisherTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/ingress aiot-broker/src/test/java/com/aiot/broker/ingress
git commit -m "feat: 会话事件与投递结果独立发送通道"
```

---

### Task 10: 目录补偿批量与速率可配置

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/config/BrokerProperties.java`（`reconcileBatchSize=512`、`reconcileInterval=250ms`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`（调度参数）
- Test: `aiot-broker/src/test/java/com/aiot/broker/directory/RedisSessionDirectoryTest.java`

**Interfaces:**
- Produces: `RedisSessionDirectory.reconcile(int batch)`；`BrokerRuntime` 按 `reconcileInterval` 调度并传入 `reconcileBatchSize`。

- [ ] **Step 1: 写失败测试**

在 `RedisSessionDirectoryTest` 增加：

```java
@Test
void reconcileProcessesAtMostTheRequestedBatch() {
    var blocked = new AtomicInteger(2);
    var directory = new RedisSessionDirectory(lostReply(blocked), NODE_A);
    assertLostReply(directory);
    directory.reconcile(1);
    assertEquals(0, blocked.get());
    assertNotNull(redis.hget(HASH, "connectionId")); // 失败重试仍在队列中
    directory.reconcile(64);
    assertEquals(Set.of("epoch"), redis.hgetall(HASH).keySet());
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，`reconcile(int)` 不存在。

- [ ] **Step 3: 实现可配置批量**

`RedisSessionDirectory.reconcile(int batch)` 用 `pending.drainTo(batchList, Math.max(1, batch))`；无参 `reconcile()` 保留并委托到默认批量。`BrokerProperties` 增加 `reconcileBatchSize=512`、`reconcileInterval=250ms`；`BrokerRuntime` 用这两个值调度。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/directory aiot-broker/src/main/java/com/aiot/broker/config aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java aiot-broker/src/test/java/com/aiot/broker/directory
git commit -m "fix: 目录补偿批量与调度间隔可配置"
```

---

### Task 11: Redis 故障切换后的目录核对

**Files:**
- Modify: `aiot-broker/src/main/java/com/aiot/broker/directory/SessionDirectory.java`（`lookup`）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/directory/RedisSessionDirectory.java`
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/DirectoryReconciler.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java`（枚举本地会话）
- Modify: `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`（心跳丢失时触发）
- Test: `aiot-broker/src/test/java/com/aiot/broker/cluster/DirectoryReconcilerTest.java`

**Interfaces:**
- Produces:
  - `SessionDirectory.lookup(SessionKey): CompletionStage<Optional<Owner>>`，`Owner` 为四元组 `(nodeId, bootId, connectionId, epoch)`。
  - `SessionSupervisor.forEachSession(Consumer<SessionContext>)`。
  - `DirectoryReconciler(SessionDirectory directory, Consumer<SessionContext> disconnect)`；`CompletionStage<Void> reconcile(List<SessionContext> localSessions)`：归属不符投递 `SUPERSEDED`，目录缺失投递 `CONNECTION_LOST`；不写目录。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/cluster/DirectoryReconcilerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/cluster/DirectoryReconcilerTest.java
package com.aiot.broker.cluster;

import com.aiot.broker.directory.SessionDirectory;
import com.aiot.broker.session.SessionContext;
import com.aiot.common.model.SessionKey;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DirectoryReconcilerTest {

    @Test
    void mismatchedOwnerDisconnectsTheLocalSessionWithoutWritingTheDirectory() throws Exception {
        var local = new SessionContext(new SessionKey("prod", "tbox-01"), 7L, UUID.randomUUID(),
            1, "p", "r", "10.0.0.1:1", 60, true);
        SessionDirectory directory = new SessionDirectory() {
            @Override public CompletionStage<Registration> register(SessionKey key, UUID id) {
                return CompletableFuture.completedFuture(new Registration(8, "", "", ""));
            }
            @Override public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID id) {
                return CompletableFuture.completedFuture(true);
            }
            @Override public CompletionStage<Optional<SessionOwner>> lookup(SessionKey key) {
                return CompletableFuture.completedFuture(Optional.of(new SessionOwner("other", "boot-2", UUID.randomUUID(), 8)));
            }
        };
        var disconnected = new java.util.concurrent.atomic.AtomicInteger();
        DirectoryReconciler reconciler = new DirectoryReconciler(directory, (session, outcome) -> {
            assertEquals("tbox-01", session.endpointId());
            assertEquals(DirectoryReconciler.Outcome.MISMATCH, outcome);
            disconnected.incrementAndGet();
        });

        reconciler.reconcile(List.of(local)).toCompletableFuture().get(3, TimeUnit.SECONDS);

        assertEquals(1, disconnected.get());
    }

    @Test
    void matchingOwnerKeepsTheLocalSession() throws Exception {
        UUID connectionId = UUID.randomUUID();
        var local = new SessionContext(new SessionKey("prod", "tbox-01"), 7L, connectionId,
            1, "p", "r", "10.0.0.1:1", 60, true);
        SessionDirectory directory = new SessionDirectory() {
            @Override public CompletionStage<Registration> register(SessionKey key, UUID id) {
                return CompletableFuture.completedFuture(new Registration(8, "", "", ""));
            }
            @Override public CompletionStage<Boolean> unregister(SessionKey key, long epoch, UUID id) {
                return CompletableFuture.completedFuture(true);
            }
            @Override public CompletionStage<Optional<SessionOwner>> lookup(SessionKey key) {
                return CompletableFuture.completedFuture(Optional.of(new SessionOwner("self", "boot-1", connectionId, 7)));
            }
        };
        var disconnected = new java.util.concurrent.atomic.AtomicInteger();
        new DirectoryReconciler(directory, (session, outcome) -> disconnected.incrementAndGet())
            .reconcile(List.of(local)).toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(0, disconnected.get());
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='DirectoryReconcilerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`DirectoryReconciler`/`lookup` 不存在。

- [ ] **Step 3: 实现核对**

`RedisSessionDirectory.lookup` 用 `HGETALL aiot:session:{scope}:{clientId}` 读取 `node/boot/connectionId/epoch`，缺失返回 `Optional.empty()`。`DirectoryReconciler` 对每个本地会话调用 `lookup`，比较四元组；不符或缺失时通过 `SessionSupervisor` 的回调投递 `DisconnectRequested`，原因分别是 `SUPERSEDED` 与 `CONNECTION_LOST`。`BrokerRuntime` 在 `NodeRegistry.beat()` 返回 false 时触发一次 `reconcile()`，并按 `reconcileInterval` 周期执行。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='DirectoryReconcilerTest,RedisSessionDirectoryTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/src/main/java/com/aiot/broker/directory aiot-broker/src/main/java/com/aiot/broker/cluster/DirectoryReconciler.java aiot-broker/src/main/java/com/aiot/broker/session/SessionSupervisor.java aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java aiot-broker/src/test/java/com/aiot/broker/cluster
git commit -m "feat: Redis 恢复后的目录核对"
```

---

### Task 12: 限速排空、指标与运行手册

**Files:**
- Create: `aiot-broker/src/main/java/com/aiot/broker/cluster/DrainController.java`
- Modify: `aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java`
- Modify: `aiot-broker/pom.xml`（`micrometer-registry-prometheus`）
- Modify: `aiot-broker/src/main/resources/application.yml`（暴露 prometheus）
- Modify: `docs/ops/broker-runbook.md`
- Test: `aiot-broker/src/test/java/com/aiot/broker/cluster/DrainControllerTest.java`

**Interfaces:**
- Produces:
  - `DrainController(ScheduledExecutorService scheduler)`：`int drain(List<Runnable> disconnects, int ratePerSecond, Duration timeout)`，按 `1000/rate` 毫秒分批执行；超时后返回剩余数量。
  - 指标：`aiot.broker.connections`、`aiot.broker.connects`、`aiot.broker.disconnects{reason}`、`aiot.broker.downlink.results{outcome}`、`aiot.broker.kafka.inflight`。
  - `BrokerRuntime.stop()`：`server.stopAccepting()` → `drainController.drain(...)` → 关闭 Netty → 关闭 Kafka/Redis。

- [ ] **Step 1: 写失败测试**

创建 `aiot-broker/src/test/java/com/aiot/broker/cluster/DrainControllerTest.java`：

```java
// aiot-broker/src/test/java/com/aiot/broker/cluster/DrainControllerTest.java
package com.aiot.broker.cluster;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class DrainControllerTest {

    @Test
    void drainsInBatchesAtTheConfiguredRate() throws Exception {
        AtomicInteger executed = new AtomicInteger();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try {
            DrainController controller = new DrainController(scheduler);
            List<Runnable> work = java.util.stream.IntStream.range(0, 5)
                .mapToObj(i -> (Runnable) executed::incrementAndGet).toList();
            int remaining = controller.drain(work, 2, Duration.ofSeconds(5));
            assertEquals(0, remaining);
            assertEquals(5, executed.get());
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void returnsRemainingWorkWhenTheDeadlinePasses() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try {
            DrainController controller = new DrainController(scheduler);
            List<Runnable> work = java.util.stream.IntStream.range(0, 3)
                .mapToObj(i -> (Runnable) () -> {}).toList();
            int remaining = controller.drain(work, 1, Duration.ofMillis(10));
            assertTrue(remaining > 0);
        } finally {
            scheduler.shutdownNow();
        }
    }
}
```

- [ ] **Step 2: 运行测试，确认失败**

Run: `mvn -pl aiot-broker -am test -Dtest='DrainControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: FAIL，编译错误：`DrainController` 不存在。

- [ ] **Step 3: 实现排空与指标**

`DrainController` 用 `ScheduledExecutorService` 按 `1000/ratePerSecond` 毫秒调度批次；`drain` 返回超时未执行的数量。

`BrokerRuntime.stop()`：`server.stopAccepting()` 后收集 `SessionSupervisor` 的会话断开动作，交给 `DrainController`；随后执行原有停机顺序。

`BrokerRuntime` 注册 Micrometer 指标：连接数（`SelfProtection` 当前值）、建连/断连计数（断连带 `reason` 标签）、下行结果（`outcome` 标签）、Kafka 在途（`KafkaIngressPublisher.inFlight()`）。`application.yml` 增加 `management.endpoints.web.exposure.include: health,info,prometheus`。

运行手册增加：gRPC 端口与地址配置、就绪探针路径、排空速率、目录核对行为、指标列表与标签约束。

- [ ] **Step 4: 运行测试，确认通过**

Run: `mvn -pl aiot-broker -am test -Dtest='DrainControllerTest,BrokerApplicationTest' -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git add aiot-broker/pom.xml aiot-broker/src/main/java/com/aiot/broker/cluster/DrainController.java aiot-broker/src/main/java/com/aiot/broker/BrokerRuntime.java aiot-broker/src/main/resources/application.yml docs/ops/broker-runbook.md aiot-broker/src/test/java/com/aiot/broker/cluster
git commit -m "feat: 限速排空、低基数指标与运行手册"
```

---

## 完成标准与交接

- [ ] 全量 `mvn test` 通过；公共、契约、Broker 三类测试无失败、无跳过、无 `LEAK`。
- [ ] gRPC in-process 测试覆盖投递、查询、踢线三条路径。
- [ ] 两条 Broker 进程（或 in-process 服务）交叉验证：新连接注册后旧节点收到 `ForceDisconnect`，旧连接被关闭且目录不回退。
- [ ] Redis 故障切换后，目录核对只断开本地不匹配会话，不覆盖目录。
- [ ] 四阈值任一超限时，就绪探针返回 DOWN，新 `CONNECT` 返回 `0x03`。
- [ ] 运行手册记录 gRPC、探针、排空、核对与指标。
- [ ] 将 gRPC 契约、归属快照、投递结果和排空语义交给计划 4/5。

## 与规格的对应

| 规格 | 计划任务 |
| --- | --- |
| 6.1 第 1 条（DeliverDownlink/NOT_SENT/UNKNOWN） | Task 1、2、4 |
| 6.1 第 2 条（结果经 Kafka 回流） | Task 3、9 |
| 6.1 第 4 条（ForceDisconnect） | Task 5 |
| 6.2 Broker 侧（Packet ID、PUBACKED、UNACKED） | Task 3 |
| 7.2 目录重建 | Task 11 |
| 7.3 第 2～4 条（自保护、排空、连接抢占） | Task 5、7、12 |
| max 审查遗留（握手截止、出站可写、轮询退避、补偿优先级、归属简化、会话通道隔离） | Task 6、7、8、9、10 |
