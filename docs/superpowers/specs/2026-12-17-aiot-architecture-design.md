# AIoT 车云通信平台架构设计

版本：1.2 评审稿 · 2026-12-18 · 适用范围：首版平台与终端接入

AIoT 负责让授权终端与云端应用可靠地交换信令，并提供通用设备运维能力。**终端通过自研 MQTT Broker 接入；应用通过 HTTPS OpenAPI 下发、通过服务端订阅（对外 Kafka Topic）接收。** 两侧不共享凭据、私有协议或数据库。

本文是设计基线，不代表功能已实现、协议已通过一致性测试或性能已经达标。前期讨论与本文有冲突时，以评审通过后的本文为准。

V1.2 在 V1.1 基础上收窄了首版实现范围：能用现成机制解决的不再自建，没有实机证据的不提前设计。被延后的设计和重新评估的条件见第 10 节。

文档分三部分：第 1 至 3 节是系统说明，依次是决策与边界、功能架构、技术架构；第 4 至 9 节是关键设计与验证门槛；第 10、11 节是延后的设计与参考依据。2026-12-18 有两处更新：增补了功能架构与技术架构两节；按终端现状把载荷格式改为按产品声明，T-Box 沿用厂商十六进制帧，其余终端统一使用 Protobuf（见 4.1）。其余设计决策没有变化。

## 1. 决策与边界

| 状态 | 内容 |
| --- | --- |
| 已确定 | 纯 Java 技术栈，车云专用 `aiot-broker`，Java 25 LTS、Netty、Apache Pekko Typed（只用于 Broker 会话）；终端先请求 HTTPS 调度接口，用一机一证的根身份（mTLS）换取 MQTT 入口域名与短期 JWT，Broker 本地验签建连；上行原帧分级首写 Kafka；MQTT 载荷格式按产品声明，T-Box 沿用由车载 CAN 报文组成的厂商十六进制帧，充电桩、换电站等其余终端统一使用平台定义的 Protobuf 协议，两种格式解码后输出同一套标准信号；下行支持 QoS 0、QoS 1 与应用层重试；全局消息 ID 统一采用本地生成的 UUIDv7。 |
| 已确定 | 首版七项 P0：设备影子、同步请求响应（RRPC）、远程配置、批量设备任务、OTA 通信、文件传输、NTP 时间同步。 |
| 已确定 | 首版三个部署单元：`aiot-broker`、`aiot-platform`、`aiot-bootstrap`。平台侧无状态，状态只存在于 Kafka、PostgreSQL 和 Redis/Valkey。 |
| 已确定 | 移出平台范围：不包含可视化规则编排、设备模拟器、远程运维隧道；运营商专网/APN/GRE/智能 DNS 就近接入由网络架构负责；标准 NTP/SNTP 授时服务由基础设施提供。 |
| 建议实现 | Spring Boot 管理服务生命周期；内部使用 Protobuf；PostgreSQL 只存控制面元数据、请求与任务记录；Redis/Valkey 存会话目录、节点心跳与吊销名单；对象存储承载大文件。 |
| 待验证 | 各型号真实 MQTT 版本与会话选项（能否接受 `Session Present=0`）、上行是否共用单一 Topic、T-Box 厂商帧的完整结构（线路编码已确认是 HEX 文本，见 4.1）、每批真实字节数与压缩率、终端回执/去重/过期能力，以及 Java 25 + Spring Boot + Netty + Pekko 依赖兼容和实测吞吐。 |

生产 MQTT 入口只接受已登记的 T-Box、充电桩和换电站。没有第三方通用 MQTT 入口，不向应用暴露任意 Topic 发布权限或内部 Kafka 原始主题。首版只实现 MQTT 3.1.1 的 QoS 0/1，对未实现的特性按规范拒绝。

车辆档案、车电绑定、换电交易、计量结算、业务告警、OTA 发布审批、长期时序分析和 AI 由外部系统负责。VIN、PACK SN 可以是信号字段，不是连接身份。停掉任一业务消费者，不应在约定配额和保留窗口内阻塞设备通信。

## 2. 功能架构

平台有三类使用方：

| 使用方 | 怎样使用平台 |
| --- | --- |
| 终端（T-Box、充电桩、换电站） | 用一机一证换取入口与 JWT，经 MQTT 上报数据、接收指令；大文件经 HTTPS 传输 |
| 业务应用 | 经 HTTPS OpenAPI 下发消息、发起同步调用，管理影子、配置与任务；经对外 Kafka Topic 订阅上行数据、在线状态与回执 |
| 平台管理员 | 经管理接口维护产品、设备与凭据，把应用的订阅关系配置为 Kafka ACL；首版不做控制台 |

### 2.1 功能全景

功能分成六个域。下图自上而下排列：应用开放面向业务应用和管理员，终端接入面向终端，中间三个域是平台自身的能力，上面的域建立在下面的域之上；运维观测覆盖全部链路。

```mermaid
flowchart LR
    subgraph USERS["使用方"]
        direction LR
        U1["业务应用"] ~~~ U2["平台管理员"]
    end

    subgraph OPEN["应用开放"]
        direction LR
        O1["应用身份与授权"] ~~~ O2["限流与幂等受理"] ~~~ O3["操作审计"] ~~~ O4["服务端订阅"]
    end

    subgraph OPS["设备运维"]
        direction LR
        P1["远程配置"] ~~~ P2["批量设备任务"] ~~~ P3["OTA 通信"] ~~~ P4["文件传输"]
    end

    subgraph MGMT["设备管理"]
        direction LR
        G1["产品管理"] ~~~ G2["设备与凭据管理"] ~~~ G3["设备影子"] ~~~ G4["在线状态与连接记录"]
    end

    subgraph MSG["消息通信"]
        direction LR
        M1["上行接入"] ~~~ M2["协议转换"] ~~~ M3["下行消息"] ~~~ M4["同步请求响应<br/>RRPC"]
    end

    subgraph ACCESS["终端接入"]
        direction LR
        A1["接入调度"] ~~~ A2["连接鉴权"] ~~~ A3["连接与会话管理"] ~~~ A4["NTP 时间同步"]
    end

    subgraph DEVS["终端"]
        direction LR
        D1["T-Box"] ~~~ D2["充电桩"] ~~~ D3["换电站"]
    end

    subgraph OBS["运维观测（覆盖以上各域）"]
        direction LR
        V1["消息阶段查询"] ~~~ V2["监控与掉线分析"] ~~~ V3["死信"]
    end
```

### 2.2 功能清单

| 功能域 | 功能 | 说明 | 详见 |
| --- | --- | --- | --- |
| 终端接入 | 接入调度 | 终端凭一机一证（mTLS）请求 HTTPS 调度接口，取得 MQTT 入口域名、短期 JWT、推荐 Keep Alive 与重连退避参数 | 7.4 |
| 终端接入 | 连接鉴权 | Broker 本地验签 JWT、核对吊销名单；终端只能在授权的 Topic 范围内发布和订阅 | 4.1、7.4 |
| 终端接入 | 连接与会话管理 | 会话只活在连接内，下行主题隐式订阅；同一终端的新连接抢占旧连接；读空闲超时断开；平台可强制断连 | 7.3 |
| 终端接入 | NTP 时间同步 | 终端经 MQTT QoS 0 发起四时间戳校时，Broker 本地直回 | 5.2、8.2 |
| 消息通信 | 上行接入 | 上行按 Topic 分成控制、实时、补传三级；QoS 1 上行在写入 Kafka 成功后才向终端确认。Broker 不解析载荷，厂商帧与 Protobuf 走同一条链路 | 第 5 节 |
| 消息通信 | 协议转换 | 按产品修订选择编解码插件，把 T-Box 的厂商十六进制帧和其余终端的 Protobuf 报文转换成同一套标准信号，下行反向编码，并提取响应关联号；超长帧与解压膨胀被拦截，坏帧进入死信 Topic | 第 4 节 |
| 消息通信 | 下行消息 | 应用下发 QoS 0 或 QoS 1 消息；平台持久受理，按服务端策略做应用层重试，逐次派发状态可查 | 6.2 |
| 消息通信 | 同步请求响应（RRPC） | 应用在一次 HTTP 调用内等待终端回复；超时返回结果未知，之后仍可按 `messageId` 查询 | 6.2、8.2 |
| 设备管理 | 产品管理 | 产品是同系列终端的通信模板，发布不可变的 `productRevision` 并保留回退点 | 2.3 |
| 设备管理 | 设备与凭据管理 | 维护设备档案与根凭据，按产品、固件版本、在线状态和标签检索；禁用设备或吊销凭据后秒级断开在线连接并阻止重连 | 2.3、7.4 |
| 设备管理 | 设备影子 | `desired`、`reported` 与版本独立维护，终端重连后只同步最新值 | 8.2 |
| 设备管理 | 在线状态与连接记录 | 当前是否在线读会话目录；每次连接的上线时间、下线时间与断开原因可按设备查询 | 8.3 |
| 设备运维 | 远程配置 | 通知、主动拉取、结构校验、应用确认与回退 | 8.2 |
| 设备运维 | 批量设备任务 | 对显式设备列表或按产品加固件版本筛选出的设备限速分批执行，可暂停、恢复、取消，逐台结果可查 | 8.2 |
| 设备运维 | OTA 通信 | 通知外部审批后的升级任务，传递签名清单，追踪阶段进度与重启后版本；验签与安装由终端完成 | 8.2 |
| 设备运维 | 文件传输 | MQTT 只做协商，文件经 HTTPS 与对象存储传输，支持断点续传与 SHA-256 校验 | 8.2 |
| 应用开放 | 应用身份与授权 | 应用以独立身份调用 OpenAPI，不与终端共享凭据 | 3.3 |
| 应用开放 | 限流与幂等受理 | 对请求限流；同一幂等键同内容返回原请求，同键异文拒绝 | 3.3、6.2 |
| 应用开放 | 操作审计 | 对经 OpenAPI 与管理接口发起的操作留审计记录 | 3.3 |
| 应用开放 | 服务端订阅 | 解码后的标准信号、在线状态与回执写入固定的对外 Kafka Topic，应用以各自的消费组订阅 | 8.1 |
| 运维观测 | 消息阶段查询 | 下行消息从受理到终态的各阶段按 `messageId` 查询 | 8.3 |
| 运维观测 | 监控与掉线分析 | 指标按产品、固件版本、Broker 节点、断开原因码等低基数维度聚合；掉线事件带原因码 | 8.3 |
| 运维观测 | 死信 | 未知版本与坏帧写入死信 Topic，带原因和解码器版本 | 4.1 |

设备影子、同步请求响应、远程配置、批量设备任务、OTA 通信、文件传输、NTP 时间同步是首版七项 P0，约束与通过条件见 8.2。其余是基础的接入、通信与管理能力。

不在平台范围内的功能见第 1 节：车辆档案、换电交易、业务告警、OTA 发布审批等由外部系统负责，平台也不做规则编排、设备模拟器和远程运维隧道。

### 2.3 产品与设备

产品是同系列终端的通信模板，包含认证方式、Topic 模板（含隐式订阅的下行主题及各自最高 QoS）、载荷格式（厂商十六进制帧或 Protobuf，见 4.1）、协议插件版本、允许的操作、帧长上限，以及三项终端能力开关：能否可靠关联回执、能否按操作号去重、能否校验指令有效期。发布不可变的 `productRevision`，保留回退点。设备使用独立的 `endpointId`、根凭据和影子。平台把产品接入模板与 JWT 公钥发布到 Redis，Broker 本地缓存。

信号模型借鉴属性、事件、服务三类定义（例如 `pack.soc`、`diagnostic.report`、`readFirmwareVersion` 仅作示例，非厂商协议原文）。

首版只提供管理接口，不做控制台。设备可按产品、固件版本、在线状态和标签检索；批量派发前仍须逐台复核最新权限与型号能力。

## 3. 技术架构

### 3.1 技术分层与选型

```mermaid
flowchart LR
    subgraph L1["使用方"]
        direction LR
        T["终端"] ~~~ X["业务应用"]
    end

    subgraph L2["入口层"]
        direction LR
        E1["MQTT 入口<br/>四层负载均衡"] ~~~ E2["接入调度入口<br/>HTTPS + mTLS"] ~~~ E3["OpenAPI 入口<br/>HTTPS"]
    end

    subgraph L3["接入层"]
        direction LR
        B["aiot-broker<br/>Netty MQTT 3.1.1<br/>Pekko Typed 会话"] ~~~ BS["aiot-bootstrap<br/>根身份校验<br/>ES256 签发"]
    end

    subgraph L4["消息层：Kafka"]
        direction LR
        K1["内部接入主题<br/>control / telemetry / history / dlq"] ~~~ K2["对外 Topic<br/>uplink / presence / receipts"]
    end

    subgraph L5["平台服务层：aiot-platform，无状态"]
        direction LR
        P1["aiot-protocol<br/>编解码"] ~~~ P2["aiot-core<br/>影子、请求、任务"] ~~~ P3["aiot-router<br/>对外写出"] ~~~ P4["aiot-openapi<br/>应用与管理接口"]
    end

    subgraph L6["数据层"]
        direction LR
        D1[("PostgreSQL<br/>控制面数据")] ~~~ D2[("Redis/Valkey<br/>会话目录与协调")] ~~~ D3[("对象存储<br/>大文件")]
    end
```

分层图只表示层次，组件之间的调用关系见 3.2。

| 类别 | 选型 | 用在哪里 | 说明 |
| --- | --- | --- | --- |
| 语言与运行时 | Java 25 LTS | 全部部署单元 | 纯 Java 技术栈 |
| 服务框架 | Spring Boot | 全部部署单元 | 管理服务生命周期 |
| 终端协议 | MQTT 3.1.1 over TLS | 终端与 `aiot-broker` | 只实现 QoS 0/1；Broker 不解析业务载荷 |
| 终端载荷 | 厂商十六进制帧、Protobuf | 终端与 `aiot-protocol` | 按产品声明：T-Box 沿用厂商帧，其余终端统一使用平台定义的 Protobuf（见 4.1） |
| 网络与编解码 | Netty | `aiot-broker` | 终止 TLS，复用 Netty 的 MQTT 编解码器 |
| 会话并发 | Apache Pekko Typed | `aiot-broker` | 每条连接一个 `SessionActor`；不叠加 Cluster Sharding、Remoting 或 Pekko Persistence |
| 平台并发 | 虚拟线程、有界平台线程池 | `aiot-platform` | 阻塞式数据库与外部调用跑在受信号量约束的虚拟线程上，CPU 密集的解码用有界线程池 |
| 消息队列 | Apache Kafka | Broker 写入，平台读写，应用消费 | 上行的第一持久化节点、Broker 结果回流通道、对外订阅出口 |
| 关系数据库 | PostgreSQL | `aiot-platform`、`aiot-bootstrap`（只读） | 只存控制面元数据、请求与任务记录；Broker 不连接 |
| 缓存与协调 | Redis/Valkey | `aiot-broker`、`aiot-platform` | 会话目录、节点心跳、吊销名单、JWT 公钥与产品模板快照、RRPC 唤醒；主从加自动故障切换 |
| 对象存储 | 对象存储服务 | `aiot-platform` 签发地址，终端经 HTTPS 访问 | 固件包、日志等大文件，经限流签发的短时 URL 访问 |
| 内部契约 | Protobuf、gRPC | `aiot-platform` 到 `aiot-broker` | 内部统一用 Protobuf，与终端的 Protobuf 协议分开定义；跨进程调用只有下行投递与强制断连 |
| 应用接口 | HTTPS OpenAPI、Kafka Topic | 业务应用 | 下发走 OpenAPI，接收走对外 Topic 加 Kafka ACL |
| 身份与安全 | X.509 一机一证、ES256 JWT | 终端建连 | 根身份经 mTLS 换取短期 JWT，Broker 本地验签 |
| 全局标识 | UUIDv7 | 全部部署单元 | 本地生成，无需分配 `workerId` |
| 运行环境 | Kubernetes | 全部部署单元 | 滚动发布先扩后缩，就绪探针与 `preStop` 排空 |
| 监控 | Prometheus 指标 | 全部部署单元 | 只用低基数标签 |

Java 25 LTS、Netty、Pekko Typed 与 UUIDv7 是已确定项，其余是建议实现（见第 1 节）。具体版本由实施计划锁定。[实施计划 1](../plans/2026-12-17-aiot-broker-access-and-uplink.md) 采用 Spring Boot 4.0.10、Netty 4.2.22.Final、Pekko 2.0.0 与 Kafka 客户端 4.4.0。

### 3.2 组件与数据流

```mermaid
flowchart LR
    D["T-Box / 充电桩 / 换电站"]
    BS["aiot-bootstrap<br/>根身份换票"]
    B["aiot-broker<br/>Netty + SessionActor"]
    KC[("Kafka 控制/回执<br/>高优通道")]
    KT[("Kafka 实时遥测 /<br/>历史补传")]
    PL["aiot-platform<br/>protocol / core / router / openapi"]
    KO[("对外 Kafka Topic")]
    X["外部业务系统"]
    S[("PostgreSQL<br/>控制面")]
    M[("Redis/Valkey<br/>会话目录")]
    F[("对象存储")]

    D -->|1. HTTPS 换取入口与 JWT| BS
    D -->|2. MQTT 上行| B
    B -.->|QoS 0 校时本地直回| D
    B -->|回执与会话事件| KC
    B -->|遥测与补传| KT
    KC -->|高优消费| PL
    KT -->|独立消费| PL
    PL -->|标准信号、在线状态、回执| KO
    KO --> X
    X -->|HTTPS 请求| PL
    PL -->|gRPC 下行投递与强制断连| B
    B -->|MQTT 下行| D
    B <-->|会话目录与节点心跳| M
    PL <-->|目录查询、RRPC 唤醒、吊销名单| M
    PL -->|请求、影子、配置与任务| S
    BS -->|设备档案只读| S
    D <-->|限流签发的 HTTPS 传输| F
```

图中的主要链路：

1. **建连**：终端先向 `aiot-bootstrap` 换取入口域名与 JWT，再与 `aiot-broker` 建立 MQTT 连接（见 7.4）。
2. **上行**：Broker 按 Topic 分级写入 Kafka，平台消费、解码后写入对外 Topic（见第 5 节）。
3. **下行**：应用调用 OpenAPI，平台查会话目录后经 gRPC 投递到持有连接的 Broker，投递结果经 Kafka 回流（见第 6 节）。
4. **校时**：Broker 本地直回，不经过 Kafka 和平台（见 5.2）。
5. **文件**：终端与对象存储之间走 HTTPS，MQTT 只做协商（见 8.2）。

### 3.3 部署单元与模块

| 部署单元 | 职责 | 依赖 |
| --- | --- | --- |
| `aiot-broker` | 终止 TCP/TLS 与 MQTT，JWT 验签，连接内会话，上行优先级分流并首写 Kafka，下行投递，本地 MQTT 校时。复用 Netty 编解码器；不解析车载业务信号，不做设备之间的发布订阅。 | Kafka、Redis |
| `aiot-platform` | 一个无状态制品，内含下表四个进程内模块。 | Kafka、PostgreSQL、Redis、对象存储 |
| `aiot-bootstrap` | 无状态 HTTPS 接入调度：校验根身份，返回 MQTT 入口域名与短期 JWT。与 OpenAPI 隔离部署。 | PostgreSQL（只读，本地缓存兜底） |

| `aiot-platform` 模块 | 唯一职责 |
| --- | --- |
| `aiot-protocol` | 按产品修订选择编解码插件（厂商帧插件或通用 Protobuf 插件），验帧、解码、编码、提取响应关联号，执行帧长与解压护栏。只做协议转换，不判定行业业务结果。 |
| `aiot-core` | 设备影子、应用请求与下行重试调度、通知加回执状态机（远程配置、OTA、文件传输共用）、批量任务、连接记录。 |
| `aiot-router` | 把标准信号、在线状态和回执写入固定的对外 Kafka Topic。 |
| `aiot-openapi` | 应用身份、授权、限流、幂等受理、RRPC 等待、查询与操作审计，以及产品、设备、凭据的管理接口。 |

模块之间是进程内调用，不设 gRPC。唯一的跨进程调用是 `aiot-platform` 到 `aiot-broker` 的下行投递与强制断连；Broker 到平台的所有结果都经 Kafka 回流。若压测显示解码与 API 争抢 CPU，用同一制品按启动参数分出只跑上行消费的实例独立扩容，不新增服务间协议。

**上行原帧不经过 PostgreSQL 收件箱，业务系统不参与 PUBACK 判定；MQTT 四时间戳校时走 Broker 本地快路径，旁路 Kafka。**

### 3.4 部署视图

```mermaid
flowchart TB
    X["业务应用"]
    T["终端"]

    subgraph IN["入口"]
        direction LR
        HO["OpenAPI 入口<br/>HTTPS"]
        HB["接入调度入口<br/>HTTPS + mTLS"]
        LB["MQTT 入口<br/>四层负载均衡"]
    end

    subgraph K8S["Kubernetes"]
        direction LR
        PL["aiot-platform<br/>无状态，多实例"]
        BS["aiot-bootstrap<br/>无状态，独立部署"]
        BR["aiot-broker<br/>按 N+1 容量基线"]
    end

    subgraph MW["有状态组件"]
        direction LR
        PG[("PostgreSQL")]
        K[("Kafka<br/>3 副本，独立故障域")]
        R[("Redis/Valkey<br/>主从 + 自动故障切换")]
        OS[("对象存储")]
    end

    X --> HO --> PL
    T --> HB --> BS
    T --> LB --> BR
    PL -->|gRPC| BR
    PL --> PG
    BS -->|只读| PG
    PL --> K
    PL --> R
    BR --> K
    BR --> R
    PL --> OS
    X -->|消费对外 Topic| K
    T -->|HTTPS 文件传输| OS
```

| 组件 | 部署形态 | 不可用时的影响与兜底 |
| --- | --- | --- |
| `aiot-broker` | 持有长连接，会话只活在连接内、不落盘。按 N+1 容量基线部署，滚动发布先扩后缩，旧实例限速排空（见 7.3） | 该节点上的终端按退避抖动重连到其他节点；平台在节点心跳过期后补发离线事件 |
| `aiot-platform` | 无状态，水平扩容。可用同一制品按启动参数分出只跑上行消费的实例 | 其余实例继续消费 Kafka；该实例上等待中的 RRPC，调用方按超时得到结果未知，仍可按 `messageId` 查询 |
| `aiot-bootstrap` | 无状态，与 OpenAPI 隔离部署，设备档案读本地缓存并异步刷新 | 本地缓存未过期的终端照常重连；首次开机或 JWT 临近过期的终端要等它恢复 |
| Kafka | 建议生产起点为 3 副本、`min.insync.replicas=2`（见 5.2） | Broker 不确认 QoS 1 上行，持续异常时收紧接收并断开受影响连接 |
| Redis/Valkey | 主从加自动故障切换，不使用 Redis Cluster（见 7.2） | Broker 保持存量连接和上行，拒绝新建连；平台对下行返回暂时不可用；切换后各 Broker 限速重写目录 |
| PostgreSQL | 只存控制面元数据、请求与任务记录，请求、子任务与连接记录表按月分区 | Broker 不连接它，建连、存量连接与上行首写不受影响；接入调度读本地缓存兜底；平台侧读写控制面数据的操作要等它恢复 |
| 对象存储 | 承载固件包、日志等大文件 | 大文件的上传与下载不可用；MQTT 信令不依赖它 |

接入调度只向终端下发负载均衡域名，不下发单个 Broker 实例地址，节点摘除和扩缩容对终端透明。

### 3.5 技术要点索引

| 关注点 | 做法 | 详见 |
| --- | --- | --- |
| 上行可靠性 | 写入 Kafka 前按 Topic 分级；Kafka 明确成功才回 `PUBACK`，同一连接按接收顺序确认 | 第 5 节 |
| 下行可靠性 | 平台按会话目录直达持有连接的 Broker；没有协议层重传，重发全部是应用层重试 | 第 6 节 |
| 协议与大包 | 载荷格式按产品声明，T-Box 用厂商十六进制帧，其余终端用 Protobuf，协议插件把两者转换成同一套标准信号；帧长上限与有界解压 | 第 4 节 |
| 会话与集群 | 连接内会话；Redis 会话目录记录归属节点与连接代次 `epoch`；心跳按节点而不是按连接 | 7.2、7.3 |
| 并发与一致性 | EventLoop 独占连接写操作，`SessionActor` 串行处理会话；平台无状态，用 PostgreSQL 行版本条件更新 | 7.1 |
| 安全 | 两阶段建连，一机一证换短期 JWT，Broker 本地验签，吊销名单加强制断连；应用侧独立身份与 Kafka ACL | 7.4、8.1 |
| 容量与发布 | N+1 静态容量基线，四个自保护阈值，发布前检查与先扩后缩 | 7.3、第 9 节 |
| 可观测 | 下行按 `messageId` 记录阶段，连接记录落库，指标只用低基数维度 | 8.3 |

## 4. 终端载荷协议、采样批次与大包护栏

### 4.1 载荷格式、线路与存储

载荷格式由产品声明，同一个 `productRevision` 只有一种。首版支持两种：

| 载荷格式 | 适用终端 | 载荷内容 | 协议由谁定义 | 协议插件 |
| --- | --- | --- | --- | --- |
| 厂商十六进制帧 | T-Box | 车载 CAN 报文按厂商协议组成的帧，逐字节定义，按位域、倍率和偏移取值 | 厂商；平台按协议文档与实机原帧适配 | 每种厂商协议一个插件 |
| Protobuf | 充电桩、换电站等 T-Box 以外的终端 | 平台统一定义的 Protobuf 消息 | 平台；`.proto` 发布给终端厂商 | 一个通用插件，全部 Protobuf 产品共用 |

T-Box 以后若改用 Protobuf，发布新的产品修订切换载荷格式即可，Broker 与应用接口不变。

**两种格式共用的规则**

- Broker 不区分载荷格式。对 Broker 来说载荷是不透明字节，两种格式共用同一条建连、分级、首写与确认链路。
- 格式差异全部收在 `aiot-protocol` 的协议插件里。插件提供 `decode`、`encode` 和 `extractCorrelation`：两种格式解码出同一套标准信号，下行由插件按产品的载荷格式编码，应用不感知终端用的是哪一种。
- Kafka 接入信封原样保留线路上的载荷，不转 JSON、Base64，不拆为逐信号消息，T-Box 的 HEX 文本也不在写入前还原成字节。排查时原帧以 HEX 展示并脱敏。
- 存量主题按产品映射。可协商的新设备可采用 `aiot/v1/{scope}/{endpointId}/up/{type}` 与 `aiot/v1/{scope}/{endpointId}/down/{type}`，通过 `type`（如 `reply`、`event`、`telemetry`、`history`、`time`）明确区分优先级与授权范围。授权须覆盖过滤器完整匹配空间，不能只做前缀校验。
- 接入事件由 Broker 绑定可信认证身份，禁止相信载荷自报身份；共享厂商主题须有可验证的来源隔离。
- 未知版本及坏帧写入死信 Topic `aiot.ingress.dlq.v1`，带原因和解码器版本。
- 校时报文不属于这两种格式，是所有产品相同的定长帧（见 5.2）。

**厂商十六进制帧**

- 产品模板声明帧在 MQTT 载荷里的线路编码：帧的原始字节，或者把每个字节写成两个十六进制字符的 HEX 文本。HEX 文本由插件先还原成字节再解帧，下行按同样方式编码；Broker 不做这一步。**首款 T-Box 已确认是 HEX 文本**（2026-12-18）。
- HEX 文本的体积是原始字节的两倍。帧长上限、带宽与存储都按线路上的实际字节计，内部接入主题里保留的原帧同样是两倍。
- 还原 HEX 文本时大小写都接受；长度为奇数或含有非十六进制字符的载荷按坏帧进入死信 Topic。
- 插件按厂商规范处理长度、校验、字节序、位域、倍率、偏移、无效码、数组与压缩。
- 以独立的厂商脱敏原帧和预期值做双向回归。

**首个 T-Box 样本（2026-12-18）**

业务方提供了一帧在网 T-Box 的上行原帧，内容是 10 秒窗口内每秒一条的位置数据。帧本身共 355 字节，线路上是 710 个字符的 HEX 文本（样本为小写）。它只覆盖一种消息，还原成字节后的结构如下：

| 部分 | 长度 | 内容 |
| --- | --- | --- |
| 帧头 | 33 字节 | 依次是 2 字节（含义未知）、17 字节 ASCII 的 VIN、5 字节 0、2 字节（含义未知）、4 字节帧时间、3 字节（含义未知） |
| 记录区 | 10 条，每条 29 字节 | 每条依次是 4 字节记录时间、4 字节记录体长度、记录体。这一帧的记录体是 21 字节，能辨认出经度、纬度（单位是百万分之一度）和一个 UTC 时间，其余字段含义未知 |
| 帧尾 | 32 字节 | SM3 摘要，覆盖它之前的全部字节 |

时间是 4 字节的按位压缩格式，从高位起依次是年（6 位，从 2020 年起算）、月（4 位）、日（5 位）、时（5 位）、分（6 位）、秒（6 位）。帧时间和记录时间是东八区时间，记录体里另有一个 UTC 时间；帧时间等于最后一条记录的时间。

由这帧样本定下的处理规则：

- 验帧先核对 SM3 摘要，不一致进入死信 Topic。SM3 不带密钥，只能发现传输损坏，不能证明来源；来源仍以连接的认证身份为准。
- 帧里的 VIN 只用来和设备档案比对，不作为身份；不一致进入死信 Topic 并审计。
- 设备时间由插件换算成 UTC，字段所用的时区按厂商协议写在插件里。
- 一帧里的多条记录解码成一个批次，每条记录保留自己的设备时间。

这帧样本没有回答的问题，仍留在门槛 1：

- 未知字段的含义，需要厂商协议文档。
- 其余消息类型。这一帧只有位置数据；约 600 个信号的全量采集是否与位置数据分开上报、各自多大，还不知道。
- 下行指令与回复帧的结构，以及其中的流水号、回执关联和有效期字段。

**Protobuf 终端协议**

- `.proto` 由平台统一定义，单独发布、单独编版本，不与平台内部的 Protobuf 契约混用。
- 消息类型由 Topic 的 `type` 段决定，不靠载荷内容猜测。
- 每条消息带统一的消息头：协议版本、消息号、设备时间。消息号由发送方生成，重发时保持不变；下行的消息号取平台的 `messageId`，并带有效期；回复带回被回复消息的消息号。因此产品模板里的三项终端能力（可靠关联回执、按操作号去重、校验指令有效期）对 Protobuf 产品是协议的必选项，终端必须实现；去重用的操作号就是消息号。
- 报文字段直接对应标准信号，插件只做字段映射与校验，没有位域、倍率和偏移换算。
- 协议演进只增加字段，不改变也不复用已有字段编号；收到未知字段时忽略。无法解析或协议版本不支持的报文进入死信 Topic。
- 以各协议版本的样例报文做新旧版本互相兼容的回归。

### 4.2 T-Box 全量采集与大包护栏

每车约 600 个信号，分 100 ms、1 s、10 s 三档采集，每 10 s 上传窗口内的**全部采样值**。默认按一个批次对应一条 MQTT PUBLISH 设计（TCP 分段由网络栈与 Netty 解帧处理）。只有厂商协议明确应用层分包时，才在解码层有界重组；Broker 按单条 PUBLISH 独立确认。

针对「10 秒全量采样（万级采样点）」与「1 KiB 单包假设」之间可能出现的**大包（20 KB–100 KB）**或**强压缩高 CPU**两种真实形态，协议层内置两条硬性护栏：

- **帧长上限**：按产品档案配置 MQTT 单帧最大字节数与 Kafka 单记录上限（预留信封开销），超限直接拒收并审计。两种载荷格式都受它约束，按线路上的实际字节计。
- **解压膨胀上限（防 zip bomb）**：支持压缩的协议必须采用流式有界解压，硬性限制最大解压后字节数，超限立即终止并写入死信 Topic，不得把未受限字节一次性读入堆内存。

解码运行在有界平台线程池。帧长与解压上限已经限定了单帧的解码开销，首版不另设单帧解码超时。

解码后的内部批次结构在拿到门槛 1 的实机原帧后再定，只预先约束三点：

- 采用紧凑的基本类型数组，不逐点创建 Java 对象，单个采样值不单独创建 Actor 或 Kafka 记录。
- 来源字段取自认证身份和设备档案，不信任载荷。
- 缺样显式表达，不补零；缺失的设备时间明确标记，不以接收时间冒充。

不论终端用厂商帧还是 Protobuf，对外只输出解码后的标准化批次一种格式；原帧保留在内部接入主题的保留窗口内供排查。内部时间统一存 UTC，对外展示默认北京时间（UTC+8）。

### 4.3 标识体系与 UUIDv7 生成规范

消息 ID 不依赖中心化发号服务或数据库自增，上行逐条消息的处理路径上没有为取号发起的远程调用。各类标识严格区分作用域，不得混用：

| 标识类别 | 作用域 | 生成方式 | 存储与传输规范 |
| --- | --- | --- | --- |
| `eventId` / `messageId` / `deliveryId` | 全局唯一 | **本地生成 UUIDv7**（RFC 9562，48 位毫秒时间戳 + 单调计数 + 随机位），无需分配 `workerId` | PostgreSQL 存原生 `uuid`，Protobuf 存固定 16 字节 `bytes`，OpenAPI 返回标准字符串 |
| `Packet ID` | 单 MQTT 连接单向（`1..65535`） | `SessionActor` 本地串行分配，收到 `PUBACK` 后回收复用 | 仅用于 MQTT 协议帧，绝不作为全局业务 ID |
| 车端协议流水号（`protocolSeq`） | 单设备（通常 2～4 字节） | 下行受理时由 Redis 按设备原子递增，按协议位宽回绕 | `(endpointId, protocolSeq) -> messageId` 写在未结束的请求记录上，由唯一索引兜底冲突 |
| `rxSeq` | 单网络连接 | `SessionActor` 本地单调递增 | 仅用于约束同连接 QoS 1 的 `PUBACK` 按序放行 |
| `epoch` | 单设备的连接代次 | 建连时由 Redis 会话目录脚本原子分配：取上一代次加一与 Redis 服务器毫秒时间的较大者，严格递增，目录数据丢失后也不回退 | 用于屏蔽旧连接的回调和过期的在线状态事件，不得用 Broker 本机时间戳或随机数替代 |

`deliveryId` 标识一次派发，同一 `messageId` 每重试一次产生一个新的 `deliveryId`。`protocolSeq` 只用于厂商十六进制帧；Protobuf 产品的消息头直接携带 `messageId`，不分配 `protocolSeq`。UUIDv7 内嵌时间戳仅用于顺序存储局部性，不作为跨节点先后依据；跨终端重传的业务去重仍依赖报文中的稳定源编号（厂商帧里的源编号，或 Protobuf 消息头里的消息号），不能仅靠新生成的 `eventId` 判重。

## 5. 上行可靠性、优先级分流与校时快路径

### 5.1 首个拥塞点前的优先级分流

为了避免车辆断网重连后的历史补传阻塞实时指令回执，**消息分级必须在 Broker 写入 Kafka 之前完成**，不能让所有上行共用单一 FIFO 主题：

| 优先级 | 逻辑 Kafka 主题 | 适用消息 | 隔离策略 |
| --- | --- | --- | --- |
| P0（高优） | `aiot.ingress.control.v1` | RRPC 响应、下行指令回执、Broker 生成的会话事件与下行投递结果 | 独立分区、独立消费池与最低资源保障，禁止被历史补传抢占 |
| P1（实时） | `aiot.ingress.telemetry.v1` | 正常周期遥测、普通设备事件 | 按稳定设备键分区，独立消费组 |
| P2（补传） | `aiot.ingress.history.v1` | 断网重连后的历史补传、后台大批量上报 | 独立限速与积压配额，允许平滑追赶 |

- **分类依据**：只按设备发布的授权 Topic 分流，零解码开销。若门槛 1 发现首款型号的上行共用单一 Topic，再按产品档案增加只读固定帧头探测；无法区分的型号在产品档案中标注「不支持回执分流」，不隐含承诺实时插队。
- **MQTT 协议顺序**：即使同一连接的消息路由到不同 Kafka 主题，对同一连接的 QoS 1 `PUBACK` 仍严格按收到 `PUBLISH` 的 `rxSeq` 顺序放行，不违反 MQTT 3.1.1 §4.6。

### 5.2 Kafka 首写确认边界与校时旁路

1. Netty 完成 TLS、握手、MQTT 解帧、大小和权限校验。跨异步边界前复制必要字段及独占字节，按所有权释放引用计数对象，禁止把已释放的 `ByteBuf` 交给 Actor。
2. **MQTT 校时旁路**：设备通过 MQTT 发起的四时间戳校时请求采用 QoS 0，由 Broker 本地直接填入 `t2/t3` 回复，**不写 Kafka、不经过 `aiot-platform`**，避免队列排队抖动破坏校时精度。校时报文是平台定义的定长帧，所有产品相同，不随产品的载荷格式变化：请求的前 8 字节是 `t1`，回复 24 字节，依次是 `t1`、`t2`、`t3`，都是大端 64 位整数的 UTC 毫秒时间。Broker 不为它解析厂商帧或 Protobuf。
3. 普通上行由 `SessionActor` 分配本连接内的 `rxSeq` 和 `eventId`，经有界发送通道，以规范化的「环境、租户、终端」作为稳定 Kafka Key 写入对应优先级主题。不按随机事件号分区。
4. 对 QoS 1，只有 Kafka 明确成功、对应 QoS 1 前序无确认缺口、原连接代次仍有效时，才向原连接发送 `PUBACK`。`send()` 返回、内存排队或 `ActorRef.tell()` 均不代表写入成功。QoS 0 没有 `PUBACK`。
5. Kafka 超时意味着结果可能未知，不得提前确认或降级为内存确认。限制在途条数、字节和等待时间；持续异常时收紧接收并断开受影响连接。
6. 平台的上行消费者独立消费、解码并写出。坏帧进入死信 Topic，成功写出结果后才推进连续完成的消费位置。崩溃重放保留 `eventId`，下游幂等；终端重发可能生成新 `eventId`，跨重发去重依赖报文里的稳定源编号，不能按 Packet ID 或 DUP 去重。

```mermaid
sequenceDiagram
    participant D as T-Box
    participant B as Broker
    participant K as Kafka 分级主题
    participant P as aiot-platform
    participant X as 对外 Topic
    D->>B: PUBLISH QoS 1 + 载荷
    B->>B: 按授权 Topic 分级
    B->>K: 写入对应优先级主题 (control / telemetry / history)
    alt 明确写入成功
        par 原连接按 rxSeq 有序确认
            K-->>B: 成功回调
            B-->>D: PUBACK
        and 分级独立消费
            K-->>P: 接入事件
            P-->>X: 解码后写出
        end
    else 失败或结果未知
        B-->>B: 不确认，限时重试与背压
    end
```

**建议生产起点**：3 个副本分布在独立故障域，`min.insync.replicas=2`、`acks=all`、`enable.idempotence=true`、`retries>0`、`max.in.flight.requests.per.connection<=5`、`unclean.leader.election.enable=false`。按目标 Kafka 版本验证选主与 ISR 语义；`acks=all` 等待当前全部同步副本，并非固定任意两个。首版按非事务幂等生产者设计。

原始日志使用 `cleanup.policy=delete`，不按终端键压缩成最新一条。时间与容量窗口覆盖中断、追赶与重放余量。Kafka 不因消费者未读而无限保留；扩分区前必须预设排空与切换边界。

## 6. 下行 QoS、RRPC、重试与内部控制面

### 6.1 跨进程控制面契约

跨进程交互只有四条路径：

1. **平台到 Broker 的下行投递（gRPC）**：受理请求的平台实例完成鉴权、登记和编码后，查询会话目录取得当前持有连接的 Broker 节点与 `epoch`，通过带截止时间的 gRPC 提交 `DeliverDownlink(deliveryId, sessionKey, epoch, qos, topic, payload, deadline)`。Broker 返回 `ACCEPTED`、`NOT_SENT`（连接不在本节点或代次不符）或因超时产生的 `UNKNOWN`。**只有 `NOT_SENT` 且未过期时才允许重新查目录或退避重试**；返回 `UNKNOWN` 时先按 `deliveryId` 向同一 Broker 核查，禁止盲发另一节点。
2. **Broker 到平台的结果回流（Kafka）**：`PUBACK` 确认、断连时仍未确认的在途投递、会话上下线事件，都由 Broker 写入 `aiot.ingress.control.v1`，由任意平台实例消费。Broker 不反向调用平台。
3. **RRPC 唤醒（Redis 发布订阅）**：消费到设备回复的平台实例先以条件更新写入首次结果，再向 Redis 频道发布 `messageId`；持有该请求 HTTP 连接的实例据此唤醒等待中的虚拟线程。通知丢失或原实例重启时，调用方按超时拿到「结果未知」，仍可凭 `messageId` 查询最终结果。
4. **强制断连（gRPC）**：设备禁用、凭据吊销或 Topic ACL 缩权提交后，平台向会话目录中的目标 Broker 发送 `ForceDisconnect(sessionKey, minEpoch, reason)`，在秒级内断开存量连接；同时写入吊销名单阻止重连（见 7.4）。

### 6.2 下行 QoS 0 / QoS 1 与应用层重试

要求 QoS 1 而产品模板对该下行主题最高只允许 QoS 0 时，受理阶段直接拒绝并返回 `QOS_UNAVAILABLE`，不静默降级。

| 事件 | QoS 0 | QoS 1 |
| --- | --- | --- |
| 发布 | `DUP=0`，无 Packet ID | `DUP=0`，分配空闲 Packet ID，在途记录保存在 `SessionActor` 内存 |
| 本地写出 | `SENT_UNCONFIRMED`，不等 PUBACK | `WAIT_PUBACK`，本地写入成功不代表对端确认 |
| 收到 PUBACK | 不适用 | 经 P0 通道回报 `PUBACKED`；只证明 MQTT 层接受，不代表设备执行成功 |
| 明确尚未发出 | 可按策略重试 | 同左 |
| 连接断开时仍未确认 | 不适用 | 经 P0 通道回报 `UNACKED_ON_DISCONNECT`，结果未知；Broker 不保留、不重传 |

**首版没有 MQTT 协议层重传。** 会话只活在连接内，正常连接上不因 PUBACK 超时重发同一报文。所有重发都是 `aiot-core` 的应用层重试：每次是新的 `deliveryId`、新的 Packet ID、`DUP=0`。

- 同一逻辑请求保持 `messageId` 和应用幂等键；每次派发产生新的 `deliveryId`，`attemptNo` 递增。应用同键同内容返回原请求，同键异文拒绝。
- 重试策略按产品和操作类型在服务端配置（最大次数、退避区间、回复等待时间），请求只带 `ttlMs`。默认只对明确未发出的临时失败退避重试（含随机抖动）。结果未知或等待回复超时后再次发布，必须同时满足：产品声明可靠回执关联，且操作天然幂等或终端支持按操作号去重。
- 持久保存已用次数、`nextRetryAt` 与绝对截止时间。通过条件更新与唯一键 `(messageId, attemptNo)` 防止多个平台实例重复领取。过期、取消、次数用尽或已有终端结果时停止派发。
- RRPC 在原调用剩余时间内等待。已知离线立即返回，不排队；超时保留 `messageId` 与未知结果，不后台补发。超时与响应通过条件更新竞争首次结果，迟到响应追加审计。产品未声明可靠回执关联时拒绝同步调用。
- 已发出字节无法撤回；要求过期绝不执行的操作，必须依赖终端有效期校验，否则拒绝受理。

```mermaid
sequenceDiagram
    participant X as 业务应用
    participant A as aiot-platform 受理实例
    participant B as aiot-broker
    participant D as T-Box
    participant K as Kafka 高优通道
    participant C as aiot-platform 消费实例

    X->>A: POST /v1/devices/{id}/rrpc
    A->>A: 登记请求、关联号、截止时间并编码
    A->>B: gRPC DeliverDownlink (按目录直达)
    B->>D: MQTT PUBLISH
    alt 在截止前匹配成功
        D->>B: 独立上行响应
        B->>K: 写入 aiot.ingress.control.v1
        K-->>C: 消费并解析关联号
        C->>C: 条件更新首次结果
        C-->>A: Redis 发布 messageId
        A-->>X: 返回设备响应
    else 等待超时
        A-->>X: 结果未知，可按 messageId 查询
    end
```

## 7. 并发、存储与集群治理

### 7.1 所有权与并发边界

| 对象 | 归属与并发方式 | 变更保护 |
| --- | --- | --- |
| MQTT 连接 | Netty EventLoop 独占 Channel 写操作 | 发送前校验 `epoch` 与可写水位 |
| MQTT 会话 | Broker 本地 Pekko `SessionActor` 串行处理上行确认与下行在途；会话随连接结束而销毁 | `sessionKey` 为隔离域 + Client ID；每次建连取得新 `epoch`，旧 `epoch` 的回调一律丢弃 |
| 设备通信状态（影子、请求、任务） | `aiot-platform` 无状态，任何实例都可处理；同一设备的上行事件由 Kafka 分区保证顺序 | PostgreSQL 行版本条件更新；在线状态事件对照会话目录的当前 `epoch`，丢弃过期者 |

Apache Pekko Typed 只用在 Broker，不叠加 Cluster Sharding、Remoting 或 Pekko Persistence。Actor 内禁止阻塞等待。平台侧的阻塞式数据库与外部调用运行在受并发信号量约束的虚拟线程上；CPU 密集解码使用有界平台线程池。

### 7.2 存储分工

| 存储 | 内容 | 约束 |
| --- | --- | --- |
| Kafka | 上行原帧、回执与会话事件、对外消息 | 上行的第一持久化节点，见 5.2 |
| PostgreSQL | 产品与设备档案、根凭据、影子、请求与派发记录、配置、任务、连接记录 | **Broker 不连接 PostgreSQL，建连路径上没有数据库事务。** 一次下行受理与首次派发领取在单事务内完成；请求、子任务与连接记录表按月分区，按保留期删除分区 |
| Redis/Valkey | 会话目录 `sessionKey -> (nodeId, bootId, epoch)`、节点心跳、JWT 吊销名单、产品模板快照、RRPC 唤醒通知 | 主从加自动故障切换，不使用 Redis Cluster（建连脚本跨会话键与节点集合键）；其余见下 |
| 对象存储 | 固件包、日志等大文件 | 经限流签发的短时 URL 访问 |

- **目录只在建连和断连时写，禁止逐连接续期。** 建连用一个脚本原子完成 `epoch` 分配、目录覆盖并返回旧归属；断连用带 `epoch` 比较的删除，防止误删新连接。
- **心跳按节点而不是按连接。** 每个 Broker 实例维护一个带过期时间的键，内含本次启动的 `bootId`。查目录时若节点心跳不存在或 `bootId` 不符，即视为离线。在线状态查询直接读会话目录。
- **节点失效后补发离线事件。** 目录同时按节点维护一个会话集合；节点心跳过期后，由抢到 Redis 锁的一个平台实例为该集合批量补发离线事件。
- **Redis 不可用时**，Broker 保持存量连接和上行，拒绝新建连并返回退避；平台对下行返回暂时不可用。Redis 故障切换后，各 Broker 限速重写自己持有的目录条目。

### 7.3 连接抢占与高水位发布防雪崩

普通连接排空不能解决“高水位集群滚动发布打挂剩余节点”的容量问题（例如 3 个节点各 80% 水位时，下线 1 台会导致剩余节点冲到 120% 引发级联雪崩）。首版用以下规则处理，不设独立的集群治理服务：

1. **N+1 静态容量基线**：假设单节点安全水位上限为 $L_{\text{safe}}$（例如 80%），$N$ 节点集群在正常运行时的平均水位上限为 $L_{\text{safe}} \times \frac{N-1}{N}$（3 节点为 53.33%，4 节点为 60.00%，5 节点为 64.00%），以承受任意单节点突发宕机而不触发雪崩。超过基线即告警并扩容。
2. **Broker 自保护**：连接数、建连速率、Netty 堆外内存、Kafka 在途积压四个维度各设独立阈值，不做加权平均。任一维度超限，就绪探针即失败（负载均衡不再分配新连接），并对新 `CONNECT` 返回退避。
3. **发布前检查与先扩后缩**：发布流水线先从监控读取当前平均水位，超过 N+1 基线则拒绝发布、先扩容。滚动策略固定为 `maxUnavailable: 0, maxSurge: 1`。旧实例在 `preStop` 钩子内按固定速率分批断开连接，终端按退避抖动重连。发布异常由人工暂停。
4. **连接抢占**：先验签再抢占，验签失败不影响旧连接。新连接写入目录后立即生效；旧连接在同一节点时由 `SessionSupervisor` 关闭，在其他节点时异步发送 `ForceDisconnect`，不等待确认。旧连接残留期间的上行仍可写入 Kafka，下行只发往目录指向的新连接。读空闲超过 `1.5 × Keep Alive` 即断开。
5. **连接内会话**：`CONNECT` 中的 Clean Session 标志不影响行为，`Session Present` 恒为 0。下行主题按产品模板隐式订阅；终端发来的 `SUBSCRIBE` 只校验是否落在模板授权范围内并回 `SUBACK`，不改变路由。遗嘱不存储不转发，异常断连由 Broker 生成带原因码的会话事件。不支持保留消息。

第 5 条**待门槛 1 确认**：若实机样本显示主力型号必须依赖 `Session Present=1`，或业务要求离线指令由协议层补发，则恢复跨节点持久会话设计（见第 10 节）。

### 7.4 HTTP 接入调度（Bootstrap Endpoint）与双层 JWT 鉴权

终端接入采用**两阶段建连 + 双层鉴权**：终端先凭长期根身份请求固定的 HTTPS 接入调度接口（如 `POST /v1/bootstrap/endpoint`），取得 MQTT 入口域名与短期 JWT，再携带该 JWT 建立 MQTT over TLS 长连接。

响应包含：主备顺序的 LB 域名列表（`host:port`）、短期 JWT（签入 `sub`=`endpointId`、`scope`、`tenantId`、`productRevision`、`aclVersion`、`jti`、带随机抖动的 `exp`）、缓存有效期 `ttlSeconds`、推荐 `keepAliveSeconds`，以及重连退避参数（`retryAfterMs`、`jitterMs`）。

1. **客户端缓存优先，禁止闪断必查 HTTP**：终端本地持久化缓存 LB 列表、JWT 与 TTL；普通弱网闪断直接重连本地未过期的 LB，**仅在首次开机、缓存或 JWT 临近过期、连续建连失败 N 次、或收到 Broker 明确拒连信号时**重新请求调度接口，防止十万车辆同时断网打爆调度服务。
2. **只下发 LB 域名，不下发单个 Broker 实例地址**：保留四层 LB 对单节点摘除和扩缩容的透明性，并确保下发域名被受信任 CA 证书的 SAN 覆盖。
3. **无状态独立部署与缓存兜底**：调度接口与业务 OpenAPI 隔离部署，设备档案读本地缓存并异步刷新，不让数据库短暂抖动阻断全网终端建连。
4. **根身份用证书**：强制 HTTPS 与 mTLS 一机一证（X.509）。Bootstrap 校验证书链，把证书映射到 `endpointId`，并核对设备未被禁用、证书未被吊销。首版不实现一机一密。
5. **建连层本地验签**：JWT 放入 MQTT `CONNECT` 的 `Password` 字段（仍走 TLS），统一采用 ES256。仅 Bootstrap 持有私钥，Broker 在内存中按 Header `kid` 保留多版本公钥以平滑轮换，验签不访问任何存储。签发与验签均以云端时钟为准，不受车端上电时钟偏差影响。
6. **防集中过期与即时吊销**：签发 `exp` 叠加随机抖动（如 `24h ± 2h`）；`CONNECT` 阶段严格拒收过期 JWT，存量合法长连接不按 `exp` 一刀切踢断。设备禁用或凭据吊销时，一方面通过 `ForceDisconnect` 秒级踢断在线连接，另一方面将 `endpointId`/`jti` 写入吊销名单（Redis，TTL 只覆盖 JWT 最大有效期，同步到各 Broker 本地内存），确保被吊销终端无法用旧 JWT 重连。
7. **调度规则首版只有一条**：全部终端指向同一个入口池。以后要按车型或批次分池，只改 Bootstrap 的映射规则并让目标终端重新换票，终端与 Broker 之间的协议不变。

## 8. 应用契约、七项 P0 与运维观测

以下接口是平台建议契约，非终端协议或已发布 API。`POST /v1/messages` 持久受理后返回 `202` 与 `messageId`，`GET /v1/messages/{messageId}` 返回请求 QoS、逐次派发状态、派发次数、截止时间与最终结果。

只读异步查询示例（数值仅作语义示范）：

```json
{
  "endpointId": "tbox-017",
  "type": "readFirmwareVersion",
  "params": {},
  "qos": 1,
  "idempotencyKey": "fw-query-017-001",
  "ttlMs": 30000,
  "expectDeviceReply": true
}
```

### 8.1 服务端订阅（对外 Kafka Topic）

外部应用不能访问内部 `aiot.ingress.*` 主题。`aiot-router` 把解码后的消息写入固定的对外 Topic：遥测按产品拆分（`aiot.uplink.{product}.v1`），在线状态与回执各一个（`aiot.presence.v1`、`aiot.receipts.v1`）。

订阅关系由管理员配置为 Kafka ACL，应用以各自的消费组消费，组内分担、组间独立。首版对外 Topic 与内部主题同集群、独立 ACL，不提供动态订阅接口、字段投影、设备子集过滤和回调推送。

### 8.2 首版七项 P0 能力与交互边界

远程配置、OTA 通信、文件传输共用一套「通知加回执」状态机：平台下发通知，终端经 HTTPS 拉取或上传，再经 MQTT 上报阶段回执，直到终态。批量任务是对这套状态机的限速扇出。

| 必验能力 | 接口或协议入口 | 关键约束与通过条件 |
| --- | --- | --- |
| 设备影子 | `GET/PATCH /v1/devices/{id}/shadow` | `desired`、`reported` 与版本独立。离线写两版，重连只同步最新值，旧确认不清除新差异，并发修改检测冲突。影子不承载远程配置。 |
| 同步请求响应（RRPC） | `POST /v1/devices/{id}/rrpc` | 经高优回执通道与 Redis 唤醒返回；并发查询倒序回复准确匹配；仅 PUBACK 不算成功；离线、超时、迟到与重复响应独立可查。 |
| 远程配置 | `POST /v1/configs/{id}/releases` | 支持通知、主动拉取、结构校验、应用确认与回退。配置内容与下发状态只在配置接口查询；回退以新修订引用旧内容。 |
| 批量设备任务 | `POST /v1/jobs` | 目标为显式设备列表或产品加固件版本筛选，受理时固化快照。逐台鉴权与检查能力，限速分批、暂停恢复、取消与逐台结果可查。调度重启不重复创建子任务。 |
| OTA 通信 | `POST /v1/ota/notifications` | 通知外部审批后的任务、传递签名清单、追踪阶段进度与重启后版本。终端自行验签与执行；撤销后不再通知；下载 100% 不等于安装成功。 |
| 文件传输 | `POST /v1/transfers` | MQTT 只做协商，文件只走 HTTPS 与对象存储（终端做 Bootstrap 已具备 HTTPS 能力）。**并发下载令牌桶与分批签发短时 URL**，防止批量 OTA 打满回源带宽；断点续传使用对象存储的范围下载与分片上传；验证过期拒绝与 SHA-256 校验。 |
| NTP 时间同步 | MQTT 校时 | **Broker 本地直回的 MQTT QoS 0 四时间戳校时**（旁路 Kafka），Broker 侧无状态；偏差计算与样本筛选在终端完成。TLS 建连前的时间来源是基础设施提供的标准 NTP，不属于平台交付物。 |

### 8.3 消息查询、连接记录与监控

- **连接记录**：会话只活在连接内，连接的历史不依赖会话存储。Broker 在建连成功和连接关闭时各写一条会话事件到 P0 通道，带 `endpointId`、`epoch`、Broker 节点、对端地址、Keep Alive、时间和断开原因码。平台消费后按 `(endpointId, epoch)` 合并成一行连接记录写入 PostgreSQL，经 `GET /v1/devices/{id}/connections` 按时间倒序查询；当前是否在线仍直接读会话目录。写入是异步的，不在建连路径上。节点失效补发的离线事件，断开时间取节点心跳过期时间并标注为估计值。被拒绝的建连不产生连接记录，只计入按原因码聚合的指标与 Broker 日志。
- **下行消息阶段**：受理、派发、Broker 接收、PUBACK、终端回复、重试与终态都记录在请求与派发记录上，按 `messageId` 查询。阶段是线性状态机，按 `attemptNo` 排序，不另建轨迹存储。
- **上行**：不逐条记录轨迹。`eventId` 写入 Kafka 记录头和日志，坏帧进入死信 Topic。
- **监控**：指标按产品、固件版本、Broker 节点、断开原因码等受控低基数维度聚合，**禁止将百万 `endpointId` 作为 Prometheus 标签**。
- **掉线**：会话事件带断开原因码（心跳超时、正常 DISCONNECT、被新连接抢占、被强制断开、发布排空），写入 `aiot.presence.v1`。批量掉线分析由消费方完成。

## 9. 容量模型、最小 PoC 与验证门槛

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
- **若 `a=100、b=200、c=300`**：每批 12,300 个采样值，平均 1.23 亿点/s；按固定 16 位无压缩计算，单批纯数值即达 24,600 字节；T-Box 线路上是 HEX 文本，为 49,200 字节。
- **若实机单包达 `s=25600` 字节（25 KiB）**：净上行增至 2.05 Gbit/s，每日载荷达 22.12 TB，三副本达 66.36 TB/天。

上述算例未计桩站、重传、协议头、信封、压缩、索引与磁盘余量。算例里的 `s` 是线路上的字节数；T-Box 用 HEX 文本，同样的帧内容在线路上和内部接入主题里都是帧字节数的两倍。**1 KiB 的单包假设没有依据**；立项容量必须以真实脱敏样本与压测分布为准。

| 门槛阶段 | 必须拿到的证据 |
| --- | --- |
| 1. 实机协议基线 | 首款在网型号脱敏 CONNECT、订阅、完整 10 s 采样窗口原帧、请求与回复；确认真实 MQTT 版本、能否接受 `Session Present=0`、上行是否共用单一 Topic、单包字节数、压缩方式，以及终端回执关联/去重/过期能力。2026-12-18 已拿到一帧 T-Box 上行位置数据，并确认线路编码是 HEX 文本（见 4.1），其余待补。 |
| 2. 最小技术 PoC | 验证 Java 25 LTS + Spring Boot + Netty + Apache Pekko Typed + Kafka 客户端依赖兼容；实测单机连接内存占用、重连风暴下 Redis 会话目录的写入延迟、压缩炸弹拦截与本地校时延迟。 |
| 3. 协议一致性与故障 | 使用独立标准 MQTT 客户端与实机交叉验证首版目标协议子集（拒绝未实现特性并返回规范错误码）；厂商十六进制帧与 Protobuf 两种载荷格式各至少一个产品走通上行解码与下行编码；注入历史积压下的 RRPC 响应、旧连接回调迟到、Broker 节点失联后的离线补发、Redis 故障切换后的目录重建、Kafka ISR 不足、确认丢失、消费未提交与在线踢人。 |
| 4. 高水位发布与压测 | 在 3–5 节点集群高水位下验证发布前检查拒绝、先扩后缩与限速排空，确认剩余节点不发生级联雪崩；叠加实时、补传、重连、OTA 并发下载与 RRPC 混合压测，分别给出云内 P95/P99、最老积压与恢复时长。 |

未完成以上四项门槛前，不对节点数量、百万在线连接、固定毫秒延迟或 99.99% 可用性做对外承诺。

## 10. 首版不做与重新评估的条件

以下设计在 V1.1 中出现过，首版有意不做。出现右列情况时再评估是否恢复。

| 延后的设计 | 首版替代做法 | 重新评估的条件 |
| --- | --- | --- |
| Core 的 `DeviceActor` 与 Kafka 分区所有权（`ownerEpoch`、分区迁移收敛） | 平台无状态，PostgreSQL 行版本条件更新 | 压测显示同一设备的并发写冲突或数据库往返成为瓶颈 |
| 跨节点持久会话、协议层重传、遗嘱、保留消息、订阅匹配树 | 连接内会话、隐式订阅、应用层重试 | 门槛 1 显示主力型号依赖 `Session Present=1`，或业务要求离线指令由协议层补发 |
| 七个模块各自独立部署、`openapi` 与 `core` 之间的 gRPC | 三个部署单元，模块进程内调用 | 某个模块的扩容或发布节奏明显不同 |
| 因果消息轨迹（`traceId`、`parentStageId`）与批量掉线诊断 | `messageId` 阶段记录、低基数指标、带原因码的会话事件 | 排障时阶段记录不足以定位问题 |
| 动态订阅接口、字段投影、设备子集过滤、回调推送、对外独立 Kafka 集群 | 固定对外 Topic 加 Kafka ACL | 出现无法直接消费 Kafka 或必须限制字段的真实消费方 |
| 独立的集群治理服务、动态权重、排空状态机与自动回滚、八维水位 | 告警、流水线检查、K8s 先扩后缩、`preStop` 限速排空、四个自保护阈值 | 节点规模或发布频率使人工处置不可行 |
| 多入口池、单元化（`unitId`）与在线车辆迁移 | 单一入口池 | 需要按车型或区域隔离，或单池容量见顶 |
| 一机一密（HMAC）根身份、第二种 JWT 签名算法 | 只实现 mTLS 一机一证与 ES256 | 新接入型号无法预置证书 |
| MQTT 分片传文件、自建 NTP 端点、影子投影配置状态 | HTTPS 传输、基础设施授时、配置独立查询 | 接入不具备 HTTPS 能力的终端 |
| 列式内部批次结构、多种输出模式、帧头探测分流、历史重放模式、单帧解码超时、型号能力矩阵 | 帧长上限、有界解压、死信 Topic、三项能力开关 | 门槛 1 的实机原帧到手后 |
| 请求级 `retryPolicy`、`attemptId` 与 `deliveryId` 并存 | 服务端按产品与操作类型配置，只保留 `deliveryId` | 同一操作确有调用方需要不同策略 |
| MQTT 5.0 | 仅 MQTT 3.1.1 | 首版通过一致性测试且有 MQTT 5 终端接入 |
| 控制台 | 管理接口 | 接口稳定后 |

## 11. 参考依据

- [OASIS MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) 与 [MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)：连接、投递、重传和顺序，重点为 §§3.1、3.3、3.8、4.3、4.4、4.6。
- [Kafka Producer](https://kafka.apache.org/41/configuration/producer-configs/) 与 [Topic 配置](https://kafka.apache.org/41/configuration/topic-configs/)：确认、幂等、复制与保留，具体参数按部署版本验证。
- [Netty MQTT](https://netty.io/4.2/api/io/netty/handler/codec/mqtt/package-summary.html)、[Pekko Typed 交互](https://pekko.apache.org/docs/pekko/current/typed/interaction-patterns.html) 与 [邮箱](https://pekko.apache.org/docs/pekko/current/typed/mailboxes.html)：编解码、异步处理与背压边界。
- [TBMQ 架构](https://tbmq.io/docs/architecture/)、[ThingsBoard Actor](https://thingsboard.io/docs/reference/architecture/actor-system/)、[IoT Gateway](https://thingsboard.io/docs/iot-gateway/what-is-thingsboard-iot-gateway/)：借鉴可靠接入、设备状态隔离与协议转换，不依赖这些服务部署。
- [阿里云物联网平台功能](https://help.aliyun.com/zh/iot/product-overview/features)、[物模型](https://help.aliyun.com/zh/iot/user-guide/what-is-a-tsl-model)、[消息流转](https://help.aliyun.com/zh/iot/user-guide/compare-data-forwarding-features)：仅参考产品、设备与应用接口的职责划分，不要求接入阿里云或改造为 Alink。
