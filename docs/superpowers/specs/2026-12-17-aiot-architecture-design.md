# AIoT 车云通信平台架构设计

版本：1.1 评审稿 · 2026-12-17 · 适用范围：首版平台与终端接入

AIoT 负责让授权终端与云端应用可靠地交换信令，并提供通用设备运维能力。**终端通过自研 MQTT Broker 接入；应用通过 HTTPS OpenAPI 下发、通过服务端订阅接收。** 两侧不共享凭据、私有协议或数据库。

本文是经架构 Review 修订后的设计基线（V1.1），不代表功能已实现、协议已通过一致性测试或性能已经达标。前期讨论与本文有冲突时，以评审通过后的本文为准。

## 1. 决策与边界

| 状态 | 内容 |
| --- | --- |
| 已确定 | 纯 Java 技术栈（不设跨语言异构抽象），车云专用 `aiot-broker`，Java 25 LTS、Netty、Apache Pekko Typed；终端先请求 HTTPS 调度接口用根身份换取主备 MQTT LB 域名与短期非对称 JWT，Broker 本地验签建连；上行原帧分级首写 Kafka；MQTT Payload 采用原生二进制；下行支持 QoS 0、QoS 1 与分层重试；全局消息 ID 统一采用本地生成的 UUIDv7。 |
| 已确定 | 首版七项 P0：设备影子、同步请求响应（RRPC）、远程配置、批量设备任务、OTA 通信、文件传输、NTP 时间同步。 |
| 已确定 | 移出平台范围：不包含可视化规则编排、设备模拟器、远程运维隧道；运营商专网/APN/GRE/智能 DNS 就近接入由网络架构负责，平台负责建连后的接入治理与路由。 |
| 建议实现 | Spring Boot 管理服务生命周期；内部使用 Protobuf（用于紧凑二进制序列化与前向模式演进）；PostgreSQL 仅承接持久化控制面元数据与任务记录，配合节点级租约与热态缓存去热写；对象存储承载大文件。 |
| 待验证 | 各型号真实 MQTT 版本、会话选项、厂商二进制帧结构、每批真实字节数与压缩率、终端回执/去重/过期能力，以及 Java 25 + Spring Boot + Netty + Pekko 依赖兼容和实测吞吐。 |

生产 MQTT 入口只接受已登记的 T-Box、充电桩和换电站。没有第三方通用 MQTT 入口，不向应用暴露任意 Topic 发布权限或内部 Kafka 原始主题。**首版协议收敛原则**：先按真实在网主力型号对齐单一协议版本（例如优先 100% 满足 MQTT 3.1.1 QoS 0/1 并按规范拒绝未实现特性），通过独立 MQTT 一致性测试后再扩展双版本/MQTT 5.0，避免首版同时自研完整双版本协议与 7 项 P0 导致范围失控。

车辆档案、车电绑定、换电交易、计量结算、业务告警、OTA 发布审批、长期时序分析和 AI 由外部系统负责。VIN、PACK SN 可以是信号字段，不是连接身份。平台只做配置化过滤、字段投影和路由。停掉任一业务消费者，不应在约定配额和保留窗口内阻塞设备通信。

## 2. 总体架构

```mermaid
flowchart LR
    D["T-Box / 充电桩 / 换电站"]
    B["aiot-broker<br/>Netty + SessionActor"]
    KC[("Kafka 控制/回执<br/>高优通道")]
    KT[("Kafka 实时遥测 /<br/>历史补传分级日志")]
    P["aiot-protocol<br/>厂商编解码与压缩护栏"]
    C["aiot-core<br/>DeviceActor / 请求与任务"]
    G["aiot-cluster<br/>HTTP 调度 / 水位准入 / 排空"]
    R["aiot-router<br/>对外订阅与配置化流转"]
    A["aiot-openapi<br/>应用接入与唤醒"]
    T["aiot-trace<br/>因果轨迹与掉线诊断"]
    X["外部业务系统"]
    S[("PostgreSQL<br/>持久化控制面")]
    M[("Redis/Valkey<br/>热态目录与缓存")]
    F[("文件服务 / 对象存储")]

    D -->|1. HTTPS 获取 LB 地址| G
    D -->|2. MQTT 二进制上行| B
    B -.->|QoS 0 校时本地直回| D
    B -->|回执与关键事件| KC
    B -->|遥测与补传分级首写| KT
    KC -->|高优消费| P
    KT -->|独立消费| P
    P -->|标准信号| R
    P -->|响应与状态事件| C
    C -->|影子、任务与回执事件| R
    R -->|隔离消费通道/受控推送| X
    X -->|HTTPS 请求| A
    A <-->|gRPC 受理与跨节点唤醒| C
    C <-->|gRPC 下行投递与强制断连| B
    B -->|MQTT 下行| D
    B <-->|节点租约与会话目录| M
    B -->|持久会话与订阅| S
    C -->|请求、配置与任务| S
    G -.->|多维水位与动态权重| B
    B -.->|阶段摘要| T
    C -.->|阶段摘要| T
    D <-->|限流签发的 HTTPS 传输| F
```

图中为逻辑模块边界，不要求首版全部拆成独立微服务。`aiot-protocol` 的编码器可由下行服务进程内调用，上行解码可按消费组独立扩容。**上行原帧不经过 PostgreSQL 收件箱，业务系统不参与 PUBACK 判定；MQTT 四时间戳校时走 Broker 本地快路径，旁路 Kafka。**

| 逻辑模块 | 唯一职责及边界 |
| --- | --- |
| `aiot-broker` | 终止 TCP/TLS 与 MQTT，认证、会话、订阅、遗嘱、保留消息、上行优先级分流、协议在途与重传、本地 MQTT 校时快路径。复用 Netty 编解码器；不解析车载业务信号。 |
| `aiot-protocol` | 按产品修订选择插件，验帧、解码、编码、提取响应关联号；执行压缩/大包护栏。只做协议转换，不判定行业业务结果。 |
| `aiot-core` | 维护逻辑在线状态、设备影子、应用请求、下行重试调度、远程配置、批量任务与 OTA 通信状态机；不持有 Netty Channel，不复制 Broker 协议队列。 |
| `aiot-cluster` | 节点注册、无状态 HTTP 接入调度（分配主备 MQTT LB 入口）、多维水位评估、发布前容量准入检查、先扩后缩（Surge）协调、分批连接排空与过载保护，防止高水位发布与重连风暴引发级联雪崩。 |
| `aiot-router` | 按应用授权将信号/事件投递至对外隔离 Kafka 主题或受控推送通道；提供配置化过滤、字段投影与格式转换，不触发行业业务动作。 |
| `aiot-openapi` | 应用身份、授权、限流、幂等受理、跨节点 RRPC 等待唤醒、查询与操作审计。应用指定终端和操作，不指定任意下行 Topic。 |
| `aiot-trace` | 采集精简的因果阶段摘要（支持按 `traceId/messageId` 全链路可查）与按型号/版本/节点/原因码聚合的批量掉线诊断，不以百万 `endpointId` 作为监控指标标签。 |
| 管理与运维 | 产品版本、设备档案、凭据/证书生命周期、设备检索分组、通信日志。文件传输独立控速，授时服务独立部署。 |

### 2.1 产品与设备

产品是同系列终端的通信模板，包含接入域、认证与 Topic 模板、协议插件版本、信号模型、允许的操作、QoS 与回执能力。按厂商、型号、固件登记「支持 / 不支持 / 未验证」，不能把临时离线误报为能力缺失。发布不可变的 `productRevision`，保留样例、变更记录、适用范围与回退点。设备使用独立的 `endpointId`、凭据、会话和影子。

信号模型借鉴属性、事件、服务三类定义（例如 `pack.soc`、`diagnostic.report`、`readFirmwareVersion` 仅作示例，非厂商协议原文）。支持原文透传、标准化输出与按权限双输出。协议版本、信号语义版本、影子版本、配置修订与固件版本相互独立。

控制台按六类入口组织：接入管理、通信开发、消息服务、设备运维、应用开放、监控调试。支持按产品、固件版本、在线状态、标签与所属节点/单元组合检索与动态分组；批量派发前仍须逐台复核最新权限与型号能力。

## 3. 二进制协议、采样批次与大包护栏

### 3.1 线路与存储格式

- MQTT Payload 是原生二进制字节，不是 HEX 文本，仅在脱敏调试界面展示 HEX。Kafka 接入信封保留原始字节，不转 JSON、Base64 或拆为逐信号消息。
- 存量主题按产品映射。可协商的新设备可采用 `aiot/v1/{scope}/{endpointId}/up/{type}` 与 `aiot/v1/{scope}/{endpointId}/down/{type}`，通过 `type`（如 `reply`、`event`、`telemetry`、`history`、`time`）明确区分优先级与授权范围。授权须覆盖过滤器完整匹配空间，不能只做前缀校验。
- 接入事件由 Broker 绑定可信认证身份，禁止相信载荷自报身份；共享厂商主题须有可验证的来源隔离。
- 协议插件提供 `decode`、`encode` 和 `extractCorrelation`，按规范处理长度、校验、字节序、位域、倍率、偏移、无效码、数组与压缩。未知版本及坏帧进入隔离区，记录原帧引用、原因和解码器版本。
- 以独立的厂商脱敏原帧和预期值做双向回归。历史重放显式标记 `replay`，禁止触发生产下行、改写生产影子或推进真实任务。

### 3.2 T-Box 全量采集与压缩/大包护栏

每车约 600 个信号，分 100 ms、1 s、10 s 三档采集，每 10 s 上传窗口内的**全部采样值**。默认按一个批次对应一条 MQTT PUBLISH 设计（TCP 分段由网络栈与 Netty 解帧处理）。只有厂商协议明确应用层分包时，才在解码层有界重组；Broker 按单条 PUBLISH 独立确认。

针对「10 秒全量采样（万级采样点）」与「1 KiB 单包假设」之间可能出现的**大包（20 KB–100 KB）**或**强压缩高 CPU**两种真实形态，协议层必须内置硬性护栏：

- **帧长上限**：按产品档案配置 MQTT 单帧最大字节数与 Kafka 单记录上限（预留信封开销），超限直接拒收并审计。
- **解压膨胀上限（防 zip bomb）**：支持压缩的协议必须采用流式有界解压，硬性限制最大解压后字节数与最大膨胀比，超限立即终止并隔离，不得把未受限字节一次性读入堆内存。
- **解码算力隔离**：使用有界 CPU 线程池并限制单帧解码耗时；超时帧进入隔离区，防止畸形报文拖垮同节点其他设备。

建议内部批次结构（Protobuf 紧凑数组，避免逐点创建 Java 对象）：

| 层次 | 建议字段 | 约束 |
| --- | --- | --- |
| 来源 | `scope, endpointId, productRevision, protocolId, codecVersion, modelVersion` | 来源由认证及设备档案确定。 |
| 追踪 | `eventId, sessionId, epoch, rxSeq, receivedAt, rawPayload` | 接入端生成事件号；Kafka 分区与 offset 在写入后获得，不预填。 |
| 采样窗口 | `batchId, startTime, durationMs, timeQuality` | 厂商批次号与平台事件号分开，缺失的设备时间明确标记，不以接收时间冒充。 |
| 周期组 | `intervalMs, sampleCount, signals[]` | 每组保留完整采样序列；缺样用有效位图或显式索引表达，不补零、不压缩时间轴。 |
| 信号列 | `signalId, values, validity, offsetsMs` | 等间隔按起点和索引还原，非等间隔保留实际偏移；采用紧凑基本类型数组。 |

内部时间统一存 UTC，控制台默认显示北京时间（UTC+8）。单个采样值不单独创建 Actor 或 Kafka 记录。

### 3.3 标识体系与 UUIDv7 生成规范

平台不引入中心化远程发号服务、Redis `INCR` 或数据库自增来生成消息 ID，避免把单点网络调用引入高并发接入链路。五类标识严格区分作用域，不得混用：

| 标识类别 | 作用域 | 生成方式 | 存储与传输规范 |
| --- | --- | --- | --- |
| `eventId` / `messageId` / `traceId` / `deliveryId` | 全局唯一 | **本地生成 UUIDv7**（RFC 9562，48 位毫秒时间戳 + 单调计数 + 随机位），无需分配 `workerId`，支持 K8s 先扩后缩零运维与抗时钟回拨 | PostgreSQL 存原生 `uuid`（顺序写入减少 B+Tree 页分裂），Protobuf 存固定 16 字节 `bytes`，OpenAPI 返回标准字符串 |
| `Packet ID` | 单 MQTT 会话单向（`1..65535`） | `SessionActor` 本地串行分配，收到 `PUBACK` 后回收复用 | 仅用于 MQTT 协议帧，绝不作为全局业务 ID |
| 车端协议流水号（`protocolSeq`） | 单设备（通常 2～4 字节） | 按设备局部递增，在 `aiot-core` 维护 `(endpointId, sessionEpoch, protocolSeq) -> messageId` 短期映射 | 适配 T-Box 紧凑二进制帧头，收到响应后先反查云端 `messageId` |
| `rxSeq` | 单网络连接 | `SessionActor` 本地单调递增 | 仅用于约束同连接 QoS 1 的 `PUBACK` 按序放行 |
| `epoch` / `nodeEpoch` / `ownerEpoch` | 单会话 / 单节点 / 单分区 | **PostgreSQL 条件事务单调递增** | 用于防脑裂与屏蔽旧回调，不得用本机时间戳或随机数替代 |

UUIDv7 内嵌时间戳仅用于顺序存储局部性，不作为跨节点严格因果顺序依据（因果顺序由 `parentStageId` 与强一致 `epoch` 保证）；跨终端重传的业务去重仍依赖厂商报文中的稳定源编号，不能仅靠新生成的 `eventId` 判重。

## 4. 上行可靠性、优先级分流与校时快路径

### 4.1 首个拥塞点前的优先级分流

为了避免车辆断网重连后的历史补传阻塞实时指令回执，**消息分级必须在 Broker 写入 Kafka 之前完成**，不能让所有上行共用单一 FIFO 主题：

| 优先级 | 逻辑 Kafka 主题 | 适用消息 | 隔离策略 |
| --- | --- | --- | --- |
| P0（高优） | `aiot.ingress.control.v1` | RRPC 响应、下行指令回执、关键会话/安全事件 | 独立分区、独立解码消费池与最低资源保障，禁止被历史补传抢占 |
| P1（实时） | `aiot.ingress.telemetry.v1` | 正常周期遥测、普通设备事件 | 按稳定设备键分区，独立消费组 |
| P2（补传） | `aiot.ingress.history.v1` | 断网重连后的历史补传、后台大批量上报 | 独立限速与积压配额，允许平滑追赶 |

- **分类依据**：优先依据设备发布的授权 Topic 直接分流（零业务解码开销）。若存量厂商所有上行共用同一 Topic，仅允许按产品档案启用只读固定帧头（魔数/消息类型字节）探测分流；无法在帧头区分的型号必须在产品档案中显式标注「不支持历史补传与回执分流」，不得隐含承诺实时插队。
- **MQTT 协议顺序**：即使同一连接的消息路由到不同 Kafka 主题，对同一连接的 QoS 1 `PUBACK` 仍严格按收到 `PUBLISH` 的 `rxSeq` 顺序放行，不违反 MQTT 3.1.1 §4.6。

### 4.2 Kafka 首写确认边界与校时旁路

1. Netty 完成 TLS、握手、MQTT 解帧、大小和权限校验。跨异步边界前复制必要字段及独占字节，按所有权释放引用计数对象，禁止把已释放的 `ByteBuf` 交给 Actor。
2. **MQTT 校时旁路**：针对设备通过 MQTT 发起的四时间戳校时请求，采用 QoS 0 由 Broker 本地直接记录 `t2/t3` 回复，**不写 Kafka、不经过 `aiot-protocol` 与 `aiot-core`**，避免异步队列排队抖动破坏校时精度。
3. 普通上行由 `SessionActor` 分配本连接内的 `rxSeq` 和 `eventId`，经有界发送通道，以规范化的「环境、租户、终端」作为稳定 Kafka Key 写入对应优先级主题。不按随机事件号分区。
4. 对 QoS 1，只有 Kafka 明确成功、对应 QoS 1 前序无确认缺口、原连接代次仍有效时，才向原连接发送 `PUBACK`。`send()` 返回、内存排队或 `ActorRef.tell()` 均不代表写入成功。QoS 0 没有 `PUBACK`。
5. Kafka 超时意味着结果可能未知，不得提前确认或降级为内存确认。限制在途条数、字节和等待时间；持续异常时收紧接收并断开受影响连接。
6. 协议服务独立消费、解码并路由。坏帧可靠隔离，成功写出可恢复结果后才推进连续完成的消费位置。崩溃重放保留 `eventId`，下游幂等；终端重发可能生成新 `eventId`，跨重发去重依赖厂商源编号，不能永久按 Packet ID 或 DUP 去重。

```mermaid
sequenceDiagram
    participant D as T-Box
    participant B as Broker
    participant K as Kafka 分级主题
    participant P as 协议服务
    participant X as 应用订阅
    D->>B: PUBLISH QoS 1 + 二进制载荷
    B->>B: 按授权 Topic / 帧头分级
    B->>K: 写入对应优先级主题 (control / telemetry / history)
    alt 明确写入成功
        par 原连接按 rxSeq 有序确认
            K-->>B: 成功回调
            B-->>D: PUBACK
        and 分级独立消费
            K-->>P: 接入事件
            P-->>X: 通过授权分发通道输出
        end
    else 失败或结果未知
        B-->>B: 不确认，限时重试与背压
    end
```

**建议生产起点**：3 个副本分布在独立故障域，`min.insync.replicas=2`、`acks=all`、`enable.idempotence=true`、`retries>0`、`max.in.flight.requests.per.connection<=5`、`unclean.leader.election.enable=false`。按目标 Kafka 版本验证选主与 ISR 语义；`acks=all` 等待当前全部同步副本，并非固定任意两个。首版按非事务幂等生产者设计；若切换事务，必须等待事务提交。

原始日志使用 `cleanup.policy=delete`，不按终端键压缩成最新一条。时间与容量窗口覆盖中断、追赶与重放余量。Kafka 不因消费者未读而无限保留；扩分区前必须预设排空与切换边界。

## 5. 下行 QoS、RRPC、重试与内部控制面

### 5.1 跨进程内部控制面契约

为避免模块解耦后出现跨节点调用盲区，明确三条同步/事件控制面路径：

1. **`aiot-core` → `aiot-broker` 下行投递（gRPC）**：Core 完成鉴权、登记和编码后，查询会话目录获取当前持有连接的 Broker 节点与 `epoch`，通过带截止时间的内部 gRPC 提交 `DeliverDownlink(deliveryId, sessionKey, epoch, qos, topic, payload, deadline)`。Broker 明确返回 `ACCEPTED`、`NOT_SENT_OFFLINE`、`NOT_SENT_OWNER_CHANGED`、`NOT_SENT_UNSUBSCRIBED`、`QOS_UNAVAILABLE` 或超时引发的 `UNKNOWN`。**仅在明确未发送（`NOT_SENT_*`）且未过期时允许重新寻址或退避重试**；返回 `UNKNOWN` 时先按 `deliveryId` 核查，禁止盲发另一节点。
2. **`aiot-openapi` ↔ `aiot-core` 跨节点 RRPC 唤醒**：HTTP 请求落到任意 `aiot-openapi` 节点后，经 gRPC 提交到负责该设备分区的 `aiot-core` 节点并携带 `callerNodeId`（或维持单次双向/响应 gRPC 流）。`aiot-core` 等待设备响应经 `aiot.ingress.control.v1` 高优通道回流并完成条件更新后，立即回调 `callerNodeId` 唤醒等待中的虚拟线程。若原 `aiot-openapi` 节点重启，客户端仍可凭 `messageId` 查询最终结果。
3. **控制面强制断连（在线踢人）**：设备禁用、凭据吊销或 Topic ACL 缩权提交后，控制面一方面通过内部广播失效各 Broker 节点的本地鉴权缓存，另一方面向会话目录中的目标 Broker 发送 `ForceDisconnect(sessionKey, minEpoch, reason)` gRPC，确保在秒级内断开存量 TCP 连接并阻止继续收发。

### 5.2 下行 QoS 0 / QoS 1 与分层重试

要求 QoS 1 而目标订阅最高仅获准 QoS 0 时，明确拒绝并返回 `QOS_UNAVAILABLE`，不静默降级。

| 事件 | QoS 0 | QoS 1 |
| --- | --- | --- |
| 首次发布 | `DUP=0`，无 Packet ID | `DUP=0`，分配空闲 Packet ID，先落可恢复的协议在途状态 |
| 本地写出 | `SENT_UNCONFIRMED`，不等 PUBACK | `WAIT_PUBACK`，本地写入成功不代表对端确认 |
| 明确尚未发出 | 可恢复的临时错误可限次重试 | 同左 |
| 原持久会话恢复 | 不做协议重传 | 按协议恢复未确认交换，原包号、原顺序、`DUP=1` |
| 无终端应用响应 | 仅满足应用重试条件才可新发布 | 先核对旧协议交换，再按应用策略决定 |

**Broker 协议重传**与 **Core 应用重试**分别计数。正常连接上不因 PUBACK 超时随意重发同一报文；MQTT 5 的错误 PUBACK（原因码 `>= 0x80`）也结束原交换，不再协议重传。成功 PUBACK 只证明 MQTT 层接受，不代表设备执行成功。

- 同一逻辑请求保持 `messageId` 和应用幂等键；每次新派发有独立 `attemptId`、`deliveryId`。应用同键同内容返回原请求，同键异文拒绝。
- 默认仅对明确未发出的临时失败进行退避重试（含随机抖动）。已发后再次发布必须同时满足：可靠回执关联、旧交换已结束或确定不可继续、操作天然幂等或终端支持稳定操作号去重。
- 持久保存策略版本、已用次数、`nextRetryAt` 与绝对截止时间。通过条件更新与唯一键 `(messageId, attemptNo)` 防止调度器重复领取。过期、取消、预算耗尽或已有终端结果时停止**新派发**，不擅自删除协议仍需恢复的在途记录。
- RRPC 在原调用剩余时间内等待。已知离线立即返回，不排队；超时保留 `messageId` 与未知结果，不后台补发。超时与响应通过条件更新竞争首次结果，迟到响应追加审计。无可靠关联能力时拒绝同步调用。
- 一次性命令禁用 retained。已发出字节无法撤回；要求过期绝不执行的操作，必须依赖终端有效期校验或等效机制，否则拒绝受理。

```mermaid
sequenceDiagram
    participant X as 业务应用
    participant A as aiot-openapi
    participant C as aiot-core
    participant B as aiot-broker
    participant D as T-Box
    participant KC as Kafka 高优通道 + 协议服务

    X->>A: POST /v1/devices/{id}/rrpc
    A->>C: gRPC 提交请求 (携带 callerNodeId)
    C->>C: 登记请求、关联号、截止时间与编码
    C->>B: gRPC DeliverDownlink (按目录直达)
    B->>D: MQTT PUBLISH
    par 仅下行 QoS 1
        D-->>B: PUBACK
        B-->>C: 异步回报协议确认
    and 等待终端应用响应
        alt 在截止前匹配成功
            D->>B: 独立上行响应
            B->>KC: 写入 aiot.ingress.control.v1
            KC-->>C: 高优解析关联号与协议结果
            C-->>A: 唤醒原等待节点并返回响应
            A-->>X: 返回设备响应
        else 等待超时
            C-->>A: 返回 messageId 与结果未知
            A-->>X: 结果未知，可按 messageId 查询
        end
    end
```

## 6. Java 并发、存储去热写与集群高水位治理

### 6.1 两种所有权与并发边界

| 对象 | 归属与并发方式 | 变更保护 |
| --- | --- | --- |
| MQTT 连接 | Netty EventLoop 独占 Channel 写操作，热态目录指向当前节点 | 发送前校验 `connectionId`、连接代次 `epoch` 与可写水位 |
| MQTT 会话 | Broker 本地 Pekko `SessionActor` 串行变更订阅、在途与确认状态 | `sessionKey` 为隔离域 + Client ID；持久恢复保留 `sessionId`，接管递增 `epoch` |
| 设备通信状态 | Kafka 消费组分配状态分区，Core 本地 `DeviceActor` 管理在线、影子与请求 | 写事务校验分区所有权代次 `ownerEpoch` 与状态版本；不把 Kafka 分区号当作 TCP 连接地址 |

采用 **Apache Pekko Typed Java API**，首版不叠加 Cluster Sharding、Remoting 或 Pekko Persistence；跨服务只传递 Protobuf 与稳定标识，不传递 `ActorRef`。Actor 内禁止阻塞等待；阻塞式数据库与外部调用运行在独立、受并发信号量约束的虚拟线程执行器上，通过 `pipeToSelf` 带操作号、代次与版本回传 Actor。CPU 密集解码使用有界平台线程池，批量遥测不逐帧经过 `DeviceActor`。

### 6.2 存储冷热分层与 PostgreSQL 去热写

为防止 PostgreSQL 在集中重连或高并发下行时因频繁行更新与 MVCC 膨胀成为瓶颈，明确冷热分层：

- **节点级租约（Node Lease）替代连接级租约**：`node_lease` 表只维护几百个 Broker 节点的短周期心跳与 `nodeEpoch`，**禁止对百万条连接逐条写库续租**。连接归属仅在建连、接管和断连时更新，并绑定 `(ownerNode, nodeEpoch, connEpoch)`；节点租约超时即批量判定其遗留会话失去写入资格。
- **热态会话目录与鉴权缓存**：使用 Redis/Valkey 缓存活跃连接路由与设备凭据，读取不打穿透数据库；状态权威写入仍走条件事务与代次校验，缓存不可用时按限流降级保护数据库。
- **下行状态写入收敛**：避免单条下行消息产生 5 次以上同步分散写事务。Core 受理与尝试领取在单事务内完成；请求历史与子任务按时间/设备哈希分区表存储，并配置按期归档与分区裁剪以控制索引与 autovacuum 开销；协议层 QoS 1 在途记录按压测确定走独立分片存储或热态日志+持久化快照，并明确单库 TPS 预算上限。

### 6.3 跨节点接管与高水位发布防雪崩（`aiot-cluster`）

普通连接排空不能解决“高水位集群滚动发布打挂剩余节点”的容量问题（例如 3 个节点各 80% 水位时，下线 1 台会导致剩余节点冲到 120% 引发级联雪崩）。集群治理必须满足以下规则：

1. **N+1 静态容量基线**：假设单节点安全水位上限为 $L_{\text{safe}}$（例如 80%），$N$ 节点集群在正常运行时的平均水位上限为 $L_{\text{safe}} \times \frac{N-1}{N}$（3 节点为 53.33%，4 节点为 60.00%，5 节点为 64.00%），以承受任意单节点突发宕机而不触发雪崩。
2. **多维资源水位独立准入**：节点实时上报连接数、建连率、TLS 握手并发、CPU、堆内存、Netty 堆外内存、Kafka 写入延迟与在途积压。**关键维度各自设立独立阈值，不做掩盖瓶颈的加权平均**；任一关键维度超限即进入 `THROTTLED` 停止分配新连接。
3. **发布前容量准入 + 先扩后缩（Surge Deployment）**：发布 Broker 前自动校验剩余可用安全容量；不足时拒绝滚动，必须先扩容新版本节点（如 Kubernetes `maxUnavailable: 0, maxSurge: 1`），通过四层负载均衡动态权重将新连接导向新节点，再对旧节点执行分批限速连接排空（`READY -> DRAINING -> DRAINED -> STOPPED`），并支持异常自动暂停与回滚。
4. **连接接管与退避保护**：先验认证再接管，认证失败不踢合法旧连接。正常交接等待旧节点关闭确认（网络等待不持数据库行锁）；旧节点失联且未超过保守租约上限（控制为秒级上限）时，对重复抢连返回规范退避响应（或按连接风暴限流），避免重连放大打死目录与新节点。MQTT 3.1.1 按 Clean Session 与既有状态设置 Session Present、保留消息、遗嘱与 `1.5 × Keep Alive` 超时。
5. **Core 分区迁移与未来单元化钩子**：Core 分区撤销时停派、限时收敛并只提交连续完成的前缀位点（100 未完成不提交 103）。数据库代次校验与 Kafka append 非原子，严格有序流须完成旧路径排空或暂停。所有设备路由键与状态索引预留 `unitId` 字段，为后续多单元隔离与南北向一致路由保留演进空间。

### 6.4 HTTP 接入调度（Bootstrap Endpoint）与双层 JWT 鉴权

终端接入采用**两阶段建连 + 双层鉴权**：T-Box 等终端先凭长期根身份请求固定的 HTTPS 接入调度接口（如 `POST /v1/bootstrap/endpoint`），按车型、批次、灰度策略、部署单元（`unitId`）及集群多维水位获取当前获准接入的主备 MQTT LB 域名与短期非对称 JWT，再携带该 JWT 与目标 LB 建立 MQTT over TLS 长连接。

响应契约建议包含：主备顺序的 LB 域名列表（`host:port`）、短期 JWT（签入 `sub`=`endpointId`、`scope`、`tenantId`、`unitId`、`productRevision`、`aclVersion`、`jti`、带随机抖动的 `exp`）、缓存有效期 `ttlSeconds`、推荐 `keepAliveSeconds`、以及拥塞时的重连退避参数（`retryAfterMs`、`jitterMs`）。落地时必须遵守六条防雪崩与安全约束：

1. **客户端缓存优先，禁止闪断必查 HTTP**：终端本地持久化缓存 LB 列表、JWT 与 TTL；普通弱网闪断直接重连本地未过期的 LB，**仅在首次开机、缓存或 JWT 临近过期、连续建连失败 N 次、或收到 Broker 明确迁移/拒连信号时**重新请求调度接口，防止十万车辆同时断网打爆 HTTP 调度服务。
2. **只下发 LB 域名，不下发单个 Broker Pod IP**：保留四层 LB 对单节点摘除和扩缩容的透明性，同时确保下发域名被受信任 CA 证书的 SAN 覆盖，避免 TLS 主机名校验失败。
3. **无状态独立部署与缓存兜底**：调度接口与业务 OpenAPI 隔离部署，路由规则与集群水位读本地热缓存并异步刷新，不让数据库短暂抖动阻断全网终端建连。
4. **双层鉴权与非对称本地验签**：
   - **换票层（Bootstrap）**：强制 HTTPS + **mTLS 一机一证（PKI X.509）**，低算力终端可采用 **一机一密（HMAC-SHA256 + `timestamp` + `nonce` 防重放）**，不暴露内部节点拓扑。
   - **建连层（MQTT `CONNECT`）**：JWT 放入 `Password` 字段（仍走 TLS），采用非对称 **Ed25519（EdDSA）或 ES256**——仅 Bootstrap 持有私钥签发，Broker 用本地内存多版本公钥（按 Header `kid` 平滑轮换）**零数据库穿透验签**，并校验 `unitId` 是否归属本池/本单元，旧缓存连错池时拒绝连接并触发终端重拉 Bootstrap。签发与验签均以云端时钟为准，不受车端上电时钟偏差影响。
5. **防集中过期与轻量级即时吊销**：签发 `exp` 叠加随机抖动（如 `24h ± 2h`）；`CONNECT` 阶段严格拒收过期 JWT，存量合法长连接禁止按 `exp` 一刀切同步踢断。设备禁用或凭据吊销时，控制面一方面通过第 5.1 节 `ForceDisconnect` gRPC 秒级踢断在线连接，另一方面将 `endpointId`/`jti` 写入轻量级吊销黑名单（TTL 仅覆盖 JWT 最大有效期，经 Redis/事件广播同步到各 Broker 本地内存），确保被吊销终端无法用旧 JWT 重连。
6. **在线车辆主动迁移闭环**：执行灰度切流、跨池扩容或单元容灾时，先在调度中心切换目标车辆的 LB 映射，再由旧池 Broker 按 6.3 节分批限速断开（支持 MQTT 5 时可附带 `Server moved / Use another server` 原因码），终端按退避抖动重新请求 Bootstrap 拿到新 LB 与新 JWT 并恢复会话。

## 7. 应用契约、七项 P0 细化与运维观测

以下接口是平台建议契约，非终端协议或已发布 API。`POST /v1/messages` 持久受理后返回 `202` 与 `messageId`，`GET /v1/messages/{messageId}` 返回请求/实际 QoS、逐次状态、协议重传次数、平台尝试次数、截止时间与最终结果。

只读异步查询示例（数值仅作语义示范）：

```json
{
  "endpointId": "tbox-017",
  "type": "readFirmwareVersion",
  "params": {},
  "qos": 1,
  "idempotencyKey": "fw-query-017-001",
  "ttlMs": 30000,
  "expectDeviceReply": true,
  "retryPolicy": {
    "maxAttempts": 3,
    "initialBackoffMs": 1000,
    "maxBackoffMs": 5000,
    "replyTimeoutMs": 4000,
    "retryOn": ["TRANSIENT_NOT_SENT", "DEVICE_REPLY_TIMEOUT"]
  }
}
```

### 7.1 服务端订阅与消息流转的交付形态

外部应用通过 `POST /v1/subscriptions` 按产品、消息类型和权限范围建立订阅，严禁访问内部 `aiot.ingress.*` 原始主题。北向按吞吐与权限分两类交付：

- **高吞吐全量/产品级信号流**：由 `aiot-router` 写入**对外隔离的 Kafka 集群或租户隔离 Topic（独立 Kafka ACL 控权）**，外部业务系统以各自消费组消费 `aiot.uplink.v1`、`aiot.presence.v1`、`aiot.receipts.v1` 等逻辑事件，组内分担、组间独立，避免盲目按应用复制全量 600 信号流导致存储成倍放大。
- **细粒度字段投影与低频回调**：需按设备子集或字段裁剪的订阅，由 `aiot-router` 在分发前校验权限并完成过滤/投影后，投递至该应用专属隔离通道或受控回调接口；无受限输出时直接拒绝，不得退回全量订阅。

### 7.2 首版七项 P0 能力与交互边界

| 必验能力 | 接口或协议入口 | 关键约束与通过条件 |
| --- | --- | --- |
| 设备影子 | `GET/PATCH /v1/devices/{id}/shadow` | `desired`、`reported` 与版本独立。离线写两版，重连只同步最新值，旧确认不清除新差异，并发修改检测冲突。**受远程配置中心托管的字段在影子中只读**，防止双入口写冲突。 |
| 同步请求响应（RRPC） | `POST /v1/devices/{id}/rrpc` | 经高优回执通道与跨节点唤醒返回；并发查询倒序回复准确匹配；仅 PUBACK 不算成功；离线、超时、迟到与重复响应独立可查。 |
| 远程配置 | `POST /v1/configs/{id}/releases` | 支持通知、主动拉取、结构校验、应用确认与回退。配置中心唯一保存内容，影子仅投影版本与状态；回退以新修订引用旧内容。 |
| 批量设备任务 | `POST /v1/jobs` | 固化目标快照，逐台鉴权与检查能力，限速分批、暂停恢复、取消与逐台结果可查。调度重启不重复创建子任务。 |
| OTA 通信 | `POST /v1/ota/notifications` | 通知外部审批后的任务、传递签名清单、追踪阶段进度与重启后版本。终端自行验签与执行；撤销后不再通知；下载 100% 不等于安装成功。 |
| 文件传输 | `POST /v1/transfers` | MQTT 协商、HTTPS + 对象存储承载大文件；仅 MQTT 设备使用受限分片。**内置并发下载令牌桶与分批签发短时 URL**，防止批量 OTA 打满回源带宽；验证双向断点续传、过期拒绝与 SHA-256 校验。 |
| NTP 时间同步 | 标准 NTP/SNTP 与 MQTT 校时 | 提供独立授时端点，以及 **Broker 本地直回的 MQTT QoS 0 四时间戳校时**（旁路 Kafka）。记录来源、偏差与往返质量，剔除高延迟样本；TLS 建连前不能依赖尚未建立的 MQTT 通道。 |

### 7.3 全链路消息轨迹与批量掉线诊断（`aiot-trace`）

- **因果消息轨迹**：普通采样式 OTel 链路无法保证任意指令必可查。平台对关键阶段（接入、分级入队、解码、投递、PUBACK、终端响应、重试）输出轻量级结构化轨迹摘要（含 `traceId`、`messageId`、`attemptId`、`parentStageId`、`nodeId`、`errorCode`），**按因果父子关系而非纯服务器时间戳重建时序**；摘要索引与原始载荷分层留存，控制存储成本。
- **监控与掉线诊断**：指标按产品、固件版本、区域/单元、Broker 节点、断开原因码等受控低基数维度聚合，**禁止将百万 `endpointId` 作为 Prometheus 标签**。聚合心跳超时、正常 DISCONNECT、休眠信号与平台发布事件，区分「车辆正常休眠」与「异常批量掉线」，输出受影响范围、恢复曲线与尚未重连清单。

## 8. 容量模型、最小 PoC 与验证门槛

设在线持续上报车辆数为 `N`，三个周期的信号数依次为 `a、b、c`，每批平均 PUBLISH 数为 `m`，每条平均 Payload 为 `s` 字节。按完整 10 s 半开采集窗口、每信号仅属一档、无缺样计算：

```text
a + b + c ≈ 600
每批采样值     P = 100a + 10b + c
批次/s         B = N / 10
PUBLISH/s      M = B × m
采样值/s       V = B × P
净上行 bit/s   R = M × s × 8
每日载荷 byte  D = M × s × 86400
```

**算例对照（非实测值）**：以 `N=100000`、`m=1`、24 小时持续上报为例：

- **若单包 `s=1024` 字节**：平均 10,000 条/s，净上行 81.92 Mbit/s，每日约 884.74 GB（十进制），三副本约 2.65 TB/天；全车集中 1 s 发完突增至 100,000 条/s。
- **若 `a=100、b=200、c=300`**：每批 12,300 个采样值，平均 1.23 亿点/s；按固定 16 位无压缩计算，单批纯数值即达 24,600 字节。
- **若实机单包达 `s=25600` 字节（25 KiB）**：净上行增至 2.05 Gbit/s，每日载荷达 22.12 TB，三副本达 66.36 TB/天。

上述算例未计桩站、重传、协议头、信封、压缩、索引与磁盘余量。**选择原生二进制不能证明 1 KiB 足以容纳全量采样**；立项容量必须以真实脱敏样本与压测分布为准。

| 门槛阶段 | 必须拿到的证据 |
| --- | --- |
| 1. 实机协议基线 | 首款在网型号脱敏 CONNECT、订阅、完整 10 s 采样窗口原帧、请求与回复；确认真实 MQTT 版本、单包字节数、压缩方式、能否按 Topic 分流回执，以及终端去重/过期能力。 |
| 2. 最小技术 PoC | 验证 Java 25 LTS + Spring Boot + Netty + Apache Pekko Typed + Kafka 客户端依赖兼容；实测单机连接内存占用、节点租约下 PostgreSQL 写入预算、压缩炸弹拦截与本地校时延迟。 |
| 3. 协议一致性与故障 | 使用独立标准 MQTT 客户端与实机交叉验证首版目标协议子集（拒绝未实现特性并返回规范错误码）；注入历史积压下的 RRPC 响应、旧连接回调迟到、节点失联租约超时、Kafka ISR 不足、确认丢失、消费未提交与在线踢人。 |
| 4. 高水位发布与压测 | 在 3–5 节点集群高水位下验证发布前容量准入拒绝、先扩后缩（Surge）、动态权重与分批排空，确认剩余节点不发生级联雪崩；叠加实时、补传、重连、OTA 并发下载与 RRPC 混合压测，分别给出云内 P95/P99、最老积压、消息轨迹查询耗时与恢复时长。 |

未完成以上四项门槛前，不对节点数量、百万在线连接、固定毫秒延迟或 99.99% 可用性做对外承诺。

## 9. 参考依据

- [OASIS MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) 与 [MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)：连接、投递、重传和顺序，重点为 §§3.1、3.3、3.8、4.3、4.4、4.6。
- [Kafka Producer](https://kafka.apache.org/41/configuration/producer-configs/) 与 [Topic 配置](https://kafka.apache.org/41/configuration/topic-configs/)：确认、幂等、复制与保留，具体参数按部署版本验证。
- [Netty MQTT](https://netty.io/4.2/api/io/netty/handler/codec/mqtt/package-summary.html)、[Pekko Typed 交互](https://pekko.apache.org/docs/pekko/current/typed/interaction-patterns.html) 与 [邮箱](https://pekko.apache.org/docs/pekko/current/typed/mailboxes.html)：编解码、异步处理与背压边界。
- [TBMQ 架构](https://tbmq.io/docs/architecture/)、[ThingsBoard Actor](https://thingsboard.io/docs/reference/architecture/actor-system/)、[IoT Gateway](https://thingsboard.io/docs/iot-gateway/what-is-thingsboard-iot-gateway/)：借鉴可靠接入、设备状态隔离与协议转换，不依赖这些服务部署。
- [阿里云物联网平台功能](https://help.aliyun.com/zh/iot/product-overview/features)、[物模型](https://help.aliyun.com/zh/iot/user-guide/what-is-a-tsl-model)、[消息流转](https://help.aliyun.com/zh/iot/user-guide/compare-data-forwarding-features)：仅参考产品、设备与应用接口的职责划分，不要求接入阿里云或改造为 Alink。
