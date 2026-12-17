# AIoT 车云通信平台架构设计

版本：1.0 评审稿 · 2026-12-17 · 适用范围：首版平台与终端接入

AIoT 负责让授权终端与云端应用可靠地交换信令，并提供通用设备运维能力。**终端通过自研 MQTT Broker 接入；应用通过 HTTPS OpenAPI 下发、通过服务端订阅接收。** 两侧不共享凭据、私有协议或数据库。

本文是设计基线，不代表功能已实现、协议已通过一致性测试或性能已经达标。前期讨论与本文有冲突时，以评审通过后的本文为准。

## 1. 决策与边界

| 状态 | 内容 |
| --- | --- |
| 已确定 | 车云专用 `aiot-broker`，Java 25、Netty、Apache Pekko Typed；上行原帧首先持久化到 Kafka；MQTT Payload 采用原生二进制；下行支持 QoS 0、QoS 1 和受控重试。 |
| 已确定 | 设备影子、同步请求响应（RRPC）、设备模拟器、远程配置、批量设备任务、OTA 通信、文件传输、NTP 时间同步都是首版 P0。 |
| 建议实现 | Spring Boot 管理服务生命周期；PostgreSQL 存控制状态；内部使用 Protobuf 契约；对象存储承载大文件。部署拆分和 Kafka 参数须经压测。 |
| 待验证 | 各型号的 MQTT 版本、会话选项、厂商帧结构、每批实际字节数及消息条数，终端回执、去重和过期能力，目标在线规模及延迟指标。 |

生产 MQTT 入口只接受已登记的 T-Box、充电桩和换电站。模拟器使用隔离的测试环境。没有第三方通用 MQTT 入口，不向应用暴露任意 Topic 发布权限或内部 Kafka 原始主题。

车辆档案、车电绑定、换电交易、计量结算、业务告警、OTA 发布审批、长期时序分析和 AI 由外部系统负责。VIN、PACK SN 可以是信号字段，不是连接身份。平台只做配置化过滤、字段映射和路由，不做可视化编排。停掉任一业务消费者，不应在约定配额和保留窗口内阻塞设备通信。

## 2. 总体架构

```mermaid
flowchart LR
    D["T-Box / 充电桩 / 换电站"]
    B["aiot-broker<br/>Netty + SessionActor"]
    K[("Kafka<br/>原始接入日志")]
    P["aiot-protocol<br/>厂商编解码"]
    C["aiot-core<br/>DeviceActor / 请求与任务"]
    R["aiot-router<br/>授权分发"]
    A["aiot-openapi<br/>应用接入"]
    X["外部业务系统"]
    S[("PostgreSQL<br/>控制状态")]
    F[("文件服务 / 对象存储")]
    D -->|MQTT 二进制上行| B
    B -->|原帧首写| K
    K -->|独立消费| P
    P -->|标准信号| R
    P -->|响应与状态事件| C
    C -->|影子、任务与回执事件| R
    R -->|服务端订阅| X
    X -->|HTTPS 请求| A
    A -->|授权请求| C
    C -->|调用协议编码器后提交投递意图| B
    B -->|MQTT 下行| D
    B -->|会话与在途| S
    C -->|请求、配置与任务| S
    D <-->|限时授权的 HTTPS 传输| F
```

图中为逻辑边界，不要求每个框独立部署。`aiot-protocol` 的编码器可由下行服务在进程内调用；上行解码可以独立扩容。图中数据库表示同类存储，各模块只写自己负责的记录。**上行原帧不经过 PostgreSQL 收件箱，业务系统不参与 PUBACK 判定。**

| 模块 | 唯一职责及边界 |
| --- | --- |
| `aiot-broker` | 终止 TCP/TLS 与 MQTT，认证、会话、订阅、遗嘱、保留消息、连接寻址、协议在途和重传。自研协议行为，复用 Netty 编解码器；不解析车载信号。 |
| `aiot-protocol` | 选择厂商版本，验帧、解码、编码和提取响应关联号。只转换协议，不判定行业业务结果。 |
| `aiot-core` | 维护逻辑在线状态、影子、应用请求和期限；配置、批量任务、OTA 通信按独立状态机运行，不复制 Broker 的会话队列。 |
| `aiot-router` | 按应用授权分发原文引用、信号或事件；管理消费进度、失败隔离与有限重放。不触发行业业务操作。 |
| `aiot-openapi` | 应用身份、授权、限流、幂等受理、查询与审计。应用指定终端和操作，不指定任意下行 Topic。 |
| 管理与运维 | 维护产品版本、设备档案、权限、模拟器、通信日志和诊断。文件传输与授时独立限额。 |

### 2.1 产品与设备

产品是同系列终端的通信模板，包含接入域、认证与 Topic 模板、协议插件版本、信号模型、允许的操作、QoS 和回执能力。按厂商、型号、固件登记「支持 / 不支持 / 未验证」，不能把离线误报为能力缺失。发布不可变的 `productRevision`，保留样例、变更记录、适用范围和回退点。设备使用独立的 `endpointId`、凭据、会话和影子。

信号模型借鉴属性、事件、服务三类定义。例如 `pack.soc` 描述数值、单位和质量；`diagnostic.report` 描述事件字段；`readFirmwareVersion` 描述请求和响应。它们是示例，不是厂商协议原文。支持原文透传、标准化输出、按权限同时输出。协议版本、信号语义版本、影子版本、配置修订和固件版本相互独立。

控制台按六类入口组织：接入管理、通信开发、消息服务、设备运维、应用开放、监控调试。产品模板和设备分组用于批量管理；每次派发仍须检查当前权限与能力。

## 3. 二进制协议与采样批次

### 3.1 线路与存储格式

- MQTT Payload 是原始字节，不是 HEX 文本。仅在脱敏调试界面展示 HEX。Kafka 接入信封保留原始字节，不先转 JSON、Base64 或逐信号消息。
- 存量主题按产品映射。可协商的新设备可采用 `aiot/v1/{scope}/{endpointId}/up/{type}` 和 `aiot/v1/{scope}/{endpointId}/down/{type}`。终端只能发送获准上行、订阅本机获准下行。授权需覆盖过滤器实际匹配范围，不能只检查字符串前缀。
- 接入事件由 Broker 写入可信来源，不能相信载荷自报的身份。共享厂商主题也必须能明确归属。拒绝未验证的跨设备路由。
- 协议插件提供 `decode`、`encode` 和 `extractCorrelation`。按实际规范处理长度、校验、字节序、位域、倍率、偏移、无效码、数组和压缩。编码后再校验大小。未知版本及坏帧进入隔离区，记录原帧引用、原因和解码器版本。
- 以独立的厂商脱敏原帧和预期值做双向回归。新旧版本可并存，先验证再切换。历史重放按原版本解码，或显式标记使用的新版本；不得改变生产影子、任务或触发下行。

### 3.2 T-Box 全量采集

每车约 600 个信号，分 100 ms、1 s、10 s 三档采集，每 10 s 上传该窗口内的**全部采样值**，不是每个信号的最后值。默认按一个批次对应一条 MQTT PUBLISH 设计。TCP 分段由网络栈和 MQTT 解帧处理，不增加 MQTT 消息数。只有厂商明确将一批拆成多条 PUBLISH 时，才按协议在解码层有界重组，处理重复、乱序、缺片和超时；Broker 按每条 PUBLISH 独立确认。

建议内部批次结构：

| 层次 | 建议字段 | 约束 |
| --- | --- | --- |
| 来源 | `scope, endpointId, productRevision, protocolId, codecVersion, modelVersion` | 来源由认证及设备档案确定。 |
| 追踪 | `eventId, sessionId, epoch, rxSeq, receivedAt, rawPayload` | 接入端生成事件号；Kafka 分区与 offset 在写入后获得，不预填。 |
| 采样窗口 | `batchId, startTime, durationMs, timeQuality` | 厂商批次号与平台事件号分开，缺失的设备时间明确标记，不以接收时间冒充。 |
| 周期组 | `intervalMs, sampleCount, signals[]` | 每组保留完整采样序列；缺样用有效位图或显式索引表达，不补零、不压缩时间轴。 |
| 信号列 | `signalId, values, validity, offsetsMs` | 等间隔按起点和索引还原，非等间隔保留实际偏移；采用紧凑数组，避免每个点一个对象。 |

时间在内部用 UTC 时间戳，控制台默认显示北京时间（UTC+8）。单个采样值不单独创建 Actor 或 Kafka 记录。平台保留通信所需的数据，长期时序存储由下游订阅者负责。

## 4. 上行可靠性：Kafka 首写

1. Netty 完成 TLS、握手、MQTT 解帧、大小和权限校验。跨异步边界前复制必要字段及独占字节，按所有权释放引用计数对象，不能把已释放的 `ByteBuf` 交给 Actor。
2. `SessionActor` 分配本连接内的 `rxSeq` 和上行 `eventId`。经有界发送通道，使用规范化的「环境、租户、终端」作为稳定 Kafka Key，按源顺序写入 `aiot.ingress.raw.v1`。不按随机事件号分区。
3. 对 QoS 1，只有 Kafka 明确成功、对应 QoS 1 前序无确认缺口、原连接代次仍有效时，才向原连接发送 `PUBACK`。按收到 PUBLISH 的顺序确认，不按 Packet ID 数值排序。`send()` 返回、内存排队或 `ActorRef.tell()` 均不代表写入成功。QoS 0 没有 PUBACK。
4. Kafka 超时意味着结果可能未知。不得提前确认或降级为内存确认。限制在途条数、字节和等待时间；持续异常时收紧接收、必要时断开受影响的连接。设备能否补回尚未上传的数据取决于终端缓存与重连能力。
5. 协议服务独立消费、解码并路由。坏帧可靠隔离，成功写出可恢复结果后才推进连续完成的消费位置。崩溃重放保留 `eventId`，下游幂等。终端重新发布可能有新 `eventId`，跨重发去重依赖可靠的厂商源编号；不能永久按 Packet ID 或 DUP 去重。

```mermaid
sequenceDiagram
    participant D as T-Box
    participant B as Broker
    participant K as Kafka
    participant P as 协议服务
    participant X as 应用订阅
    D->>B: PUBLISH QoS 1 + 二进制载荷
    B->>K: 原帧和可信来源
    alt 明确写入成功
        par 原连接满足按序确认条件
            K-->>B: 成功回调
            B-->>D: PUBACK
        and 独立消费
            K-->>P: 接入事件
            P-->>X: 通过授权分发通道输出
        end
    else 失败或结果未知
        B-->>B: 不确认，限时重试与背压
    end
```

**建议生产起点**：3 个副本分布在独立故障域，`min.insync.replicas=2`、`acks=all`、`enable.idempotence=true`、`retries>0`、`max.in.flight.requests.per.connection<=5`、`unclean.leader.election.enable=false`。按目标 Kafka 版本验证选主与 ISR 语义。`acks=all` 等待当前全部同步副本，并非固定任意两个。首版按非事务幂等生产者设计；若切换事务，必须等待事务提交。

原始日志使用 `cleanup.policy=delete`，不按终端键压缩成最新一条。时间和容量窗口都要覆盖中断、追赶及重放余量。Kafka 不因消费者未读而无限保留。副本确认不代表永久保存或端到端恰好一次。扩分区会改变键映射，必须预设排空与切换边界。

## 5. 下行 QoS、RRPC 与重试

应用通过 HTTPS 指定 `endpointId`、操作和参数。Core 校验调用身份、产品能力、目标权限及期限，持久登记请求、幂等摘要、关联号和待发意图，再由插件编码。Broker 按当前连接目录定位节点，复核代次、订阅、QoS 与剩余期限。未订阅不等于离线；要求 QoS 1 而实际订阅最高仅获准 QoS 0 时，拒绝并返回 `QOS_UNAVAILABLE`，不静默降级。

| 事件 | QoS 0 | QoS 1 |
| --- | --- | --- |
| 首次发布 | `DUP=0`，无 Packet ID | `DUP=0`，分配未占用的 Packet ID，先保存可恢复的在途记录 |
| 本地写出 | `SENT_UNCONFIRMED`，不等 PUBACK | `WAIT_PUBACK`，本地写入成功不代表对端确认 |
| 明确尚未发出 | 可恢复的临时错误可限次重试 | 同左 |
| 原持久会话恢复 | 不做协议重传 | 按协议恢复未确认交换，原包号、原顺序、`DUP=1` |
| 无终端应用响应 | 仅满足应用重试条件才可新发布 | 先核对旧协议交换，再按应用策略决定 |

**Broker 协议重传**与 **Core 应用重试**分别计数。正常连接上不因 PUBACK 计时器超时随意重发同一报文。MQTT 5 的错误 PUBACK（原因码不小于 `0x80`）也结束原交换，不能继续协议重传。成功 PUBACK 只证明 MQTT 层接受，不能标记设备操作成功。

- 同一逻辑请求保持 `messageId` 和应用幂等键；每次新派发有独立 `attemptId`、`deliveryId`。一次派发的内部重查与协议重传保持投递标识不变。应用同键同内容返回原请求，同键异文拒绝。
- 默认仅对明确未发出的临时失败进行限次退避和抖动。已发后再次发布必须有可靠回执关联、旧交换已结束或确定不能继续、操作天然幂等或终端支持稳定操作号去重。写结果未知时先按 `deliveryId` 核实，不向另一节点盲发。
- 持久保存策略版本、已用次数、`nextRetryAt` 和绝对截止时间。条件更新与唯一的 `(messageId, attemptNo)` 防止调度器重复领取。过期、取消、预算耗尽或已有终端结果时停止**新派发**，不擅自清除协议要求恢复的在途交换。
- RRPC 在原调用期限内等待。已知离线立即返回，不排队；超时保留 `messageId` 和未知结果，不后台补发。设备响应经上行 Kafka 首写后关联，超时与响应条件更新竞争首次结果，迟到响应追加审计。无可靠关联能力时不支持同步调用。
- 一次性命令不用 retained。已进入网络的字节不能撤回。要求过期绝不执行的操作，必须有终端有效期校验或已验证的等效保证；不具备则拒绝。配置、影子只对齐当前有效目标，批量任务可在首次派发前等待上线。

接口分别记录受理、传输、终端响应和重试调度状态。终端响应可能早于协议确认，不得用迟到的 PUBACK 覆盖已记录的结果。协议重传次数不消耗应用尝试预算。

以下以只读 RRPC 为例。设备回复本身是一条新的上行消息，与下行的 MQTT 确认无关。

```mermaid
sequenceDiagram
    participant X as 应用
    participant C as API 与 Core
    participant B as Broker
    participant D as T-Box
    participant U as Kafka 与协议服务
    X->>C: 查询固件版本
    C->>C: 登记请求、关联号和期限
    C->>B: 已编码的投递意图
    B->>D: PUBLISH
    par 仅下行 QoS 1
        D-->>B: PUBACK
        B-->>C: 记录协议确认
    and 等待设备响应
        alt 在截止前匹配成功
            D->>B: 独立上行响应
            B->>U: 上行原帧首写
            U-->>C: 解析关联号和协议结果
            C-->>X: 返回设备响应
        else 超时
            C-->>X: 结果未知，可按 messageId 查询
        end
    end
```

## 6. Java 并发与集群恢复

### 6.1 两种所有权

| 对象 | 归属与并发方式 | 变更保护 |
| --- | --- | --- |
| MQTT 连接 | Netty EventLoop 独占 Channel 写操作，Broker 会话目录指向当前节点 | 发送前校验 `connectionId`、连接代次 `epoch` 和可写水位 |
| MQTT 会话 | Broker 本地 Pekko `SessionActor` 串行变更订阅、在途与确认状态 | `sessionKey` 为隔离域和 Client ID；持久会话恢复保留 `sessionId`，每次接管更新 `epoch` |
| 设备通信状态 | Kafka 消费组分配状态分区，Core 本地 `DeviceActor` 管理请求、在线与影子状态 | 写事务检查分区所有权代次 `ownerEpoch` 和状态版本，不能把 Kafka 分区号当作连接地址 |

采用 **Apache Pekko Typed Java API**，不自研通用 Actor 框架。首版不叠加 Cluster Sharding、Remoting 或 Pekko Persistence。跨服务传递稳定标识和消息，不传 `ActorRef`。同一终端需要共同排序的状态进入同一有序流；不承诺跨 Topic 全局有序。

Actor 内不阻塞等待自己的回执。数据库等阻塞调用在独立、受限的虚拟线程执行器上运行，用 `pipeToSelf` 等方式把结果、操作号、代次和版本送回 Actor。对同一状态键限制并发写。CPU 密集解码使用有界执行器，遥测不逐点进入设备邮箱。Kafka 生产者即便异步发送，也可能等待元数据或缓冲，不能让它阻塞网络线程。

限额按节点、应用和终端同时控制。区分交互回执、批量遥测、文件与后台重试，防止慢连接占满共享资源。监视死信、在途和最长等待；仅靠有界邮箱不能保证消息可靠。Actor 空闲停止前移交未决工作，父级确认终止再重建。监督重启不自动恢复失败的消息。

### 6.2 连接接管与消费分区迁移

1. 先验证设备、隔离域、凭据和 Client ID 绑定，认证失败不得挤掉合法旧连接。新节点请求接管时，旧节点停止派发、关闭连接并移交状态。等待网络时不长期持有数据库行锁。
2. 目录使用具备单一写入权的条件事务和保守租约。续租失败的旧节点在安全期限前停写。无法证明旧节点已失去写入资格时，延迟或拒绝接管，不凭缓存放行。旧回调不得向新连接写 ACK 或把新会话标为离线。
3. MQTT 3.1.1 按 Clean Session 与既有状态设置 Session Present，恢复订阅和未确认交换，清理会话不清除保留消息。正常 DISCONNECT 抑制该连接遗嘱；异常断开按协议处理。Keep Alive 非零时，连续 1.5 倍该时长未收到控制报文则断开。MQTT 5 的 Clean Start、会话过期和遗嘱延迟分别映射。
4. Core 分区撤销时停派、限时收敛并提交安全消费位置。新负责人取得新写入代次再推进。若 offset 100 未完成而 101、102 完成，不能提交 103。恢复后重新加载未决状态和截止时间。

数据库代次校验和 Kafka append 并非原子操作。旧帧可能晚到，保留真实历史，投影按可信代次和版本防回滚。严格有序流必须验证旧路径排空或写入隔离，无法证明时暂停，不能依赖幂等生产者自动隔离另一节点。

## 7. 应用契约与首版验收

以下接口是平台建议，不是终端协议，也不是已经发布的 API。`POST /v1/messages` 持久受理后返回 `202` 与 `messageId`，`GET /v1/messages/{messageId}` 返回请求和实际 QoS、逐次状态、重试计数、期限与最终结果。

只读异步查询示例，数值不作为全局默认值：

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

`maxAttempts` 包含首次派发，应用只能收紧产品策略。示例中的响应超时重试仅在第 5 节条件满足时生效。

`POST /v1/subscriptions` 按产品、消息类型和范围授权。应用以独立消费组接收 `aiot.uplink.v1`、`aiot.presence.v1` 和 `aiot.receipts.v1` 等逻辑事件。组内分担，组间独立。直订阅交付选定输出；精细流转只做授权过滤、投影和格式转换。没有受限输出时拒绝，不回退全量。原文、已解码信号、文件和指令权限分开授予。

| 必验能力 | 接口或协议入口 | 通过条件 |
| --- | --- | --- |
| 设备影子 | `GET/PATCH /v1/devices/{id}/shadow` | `desired`、`reported` 与版本独立。离线写两版，重连只同步最新值，旧确认不清除新差异，并发修改可检测冲突。 |
| 同步请求响应（RRPC） | `POST /v1/devices/{id}/rrpc` | 并发查询倒序回复仍正确匹配；仅 PUBACK 不算执行成功；离线、超时、迟到和重复响应有独立结果。 |
| 设备模拟器 | `POST /v1/simulations` | 使用真实 MQTT 和隔离身份，能模拟原帧、弱网、重连、重复、乱序及漂移；不能访问生产。独立客户端与实机交叉验证。 |
| 远程配置 | `POST /v1/configs/{id}/releases` | 支持通知、拉取、结构校验、应用确认和回退。配置中心唯一保存内容，影子只投影版本和状态；回退以新修订引用旧内容。 |
| 批量设备任务 | `POST /v1/jobs` | 固化目标快照，逐台鉴权与检查能力，限速分批、暂停恢复、取消和逐台结果可查。调度重启不重复创建子任务。 |
| OTA 通信 | `POST /v1/ota/notifications` | 通知获批任务、传递签名清单、追踪进度与重启后版本。终端校验签名及适配性并决定本地执行。撤销后不再通知；下载完成不等于安装成功。 |
| 文件传输 | `POST /v1/transfers` | MQTT 协商、HTTPS 与对象存储承载大文件；仅支持 MQTT 的设备可采用受限分片。双向中断续传、授权过期、大小与 SHA-256 校验均须验证。 |
| NTP 时间同步 | 标准 NTP/SNTP 与 MQTT 校时 | 提供独立授时端点及四时间戳校时，记录来源、时间偏差和往返质量。高延迟样本剔除，断网重连校准，TLS 建连前不能依赖尚未建立的 MQTT 通道。 |

## 8. 容量模型与验证门槛

设在线持续上报车辆数为 `N`，三个周期的信号数依次为 `a、b、c`，每批平均 PUBLISH 数为 `m`，每条平均 Payload 为 `s` 字节。按完整的 10 s 半开采集窗口、每信号仅属于一档、无缺样计算：

```text
a + b + c ≈ 600
每批采样值     P = 100a + 10b + c
批次/s         B = N / 10
PUBLISH/s      M = B × m
采样值/s       V = B × P
净上行 bit/s   R = M × s × 8
每日载荷 byte  D = M × s × 86400
```

**算例，不是实测值**：以 `N=100000`、`m=1`、`s=1024` 计算，平均 10,000 条/s，净上行 81.92 Mbit/s，每日约 884.74 GB（十进制），三副本每日约 2.65 TB。若所有车辆集中在 1 s 内发完则为 100,000 条/s。未含桩站、重传、协议开销、事件信封、压缩、索引和余量。

若另假设 `a=100、b=200、c=300`，每批 12,300 个采样值，平均 1.23 亿点/s。若每值固定 16 位，单批仅数值就需 24,600 字节。**选择原生二进制并不能证明约 1 KB 的单包足以容纳全量采样。** 两个算例分别用于网络和解码估算，不能把它们合并成已验证的负载。容量规划前必须测量实际分布。

| 验证项 | 必须拿到的证据 |
| --- | --- |
| 实机协议 | 各型号脱敏 CONNECT、订阅、完整采样窗口、请求与回复；确认实际协议版本、QoS、会话、去重、过期、分包及编码方式。只实现 QoS 0/1 的原型不能宣称完整 MQTT 3.1.1 兼容。 |
| 真实负载 | 分周期信号数、每批字节与报文数的均值和 P99、峰值集中度、离线补传窗口、桩站流量、应用扇出、文件带宽和下行并发。 |
| 协议与故障 | 模拟旧连接迟到、会话恢复、清理会话、Kafka ISR 不足、确认丢失、消费未提交、重试与回执竞争。验证无提前确认、无旧状态覆盖、无静默降级。 |
| 隔离和安全 | 终端独立凭据、TLS、轮换与吊销；终端与应用身份分离，模拟环境与生产环境隔离。验证越权拒绝、操作审计、日志脱敏及原帧限期访问。 |
| 混合压测 | 同时回放实时、补传、重连、任务、文件与 RRPC。分别记录每连接内存、建连率、Kafka 确认与 PUBACK 延迟、解码点数、回执 P95/P99、在途字节、最老积压与恢复耗时。 |

发生积压时按应用预警、限流、扩容或在授权下归档。若超过保留窗口，显式报告缺口。监控、指标和追踪可采用 OpenTelemetry、Prometheus、Grafana。未完成实机与混合负载验证前，不给出节点数、百万连接、固定延迟或可用性承诺。

## 9. 参考依据

- [OASIS MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) 与 [MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)：连接、投递、重传和顺序，重点为 §§3.1、3.3、3.8、4.3、4.4、4.6。
- [Kafka Producer](https://kafka.apache.org/41/configuration/producer-configs/) 与 [Topic 配置](https://kafka.apache.org/41/configuration/topic-configs/)：确认、幂等、复制与保留。具体参数按部署版本验证。
- [Netty MQTT](https://netty.io/4.2/api/io/netty/handler/codec/mqtt/package-summary.html)、[Pekko Typed 交互](https://pekko.apache.org/docs/pekko/current/typed/interaction-patterns.html) 与 [邮箱](https://pekko.apache.org/docs/pekko/current/typed/mailboxes.html)：编解码、异步处理和背压边界。
- [TBMQ 架构](https://tbmq.io/docs/architecture/)、[ThingsBoard Actor](https://thingsboard.io/docs/reference/architecture/actor-system/)、[IoT Gateway](https://thingsboard.io/docs/iot-gateway/what-is-thingsboard-iot-gateway/)：借鉴可靠接入、设备状态隔离和协议转换，不依赖这些服务部署。
- [阿里云物联网平台功能](https://help.aliyun.com/zh/iot/product-overview/features)、[物模型](https://help.aliyun.com/zh/iot/user-guide/what-is-a-tsl-model)、[消息流转](https://help.aliyun.com/zh/iot/user-guide/compare-data-forwarding-features)：仅参考产品与应用接口的职责划分，不要求接入阿里云或改造为 Alink。
