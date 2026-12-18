# AIoT 车云通信平台

面向 T-Box、充电桩和换电站的双向信令与设备运维平台。首版供单企业内部使用，终端通过自研 MQTT Broker 接入，业务应用分别授权使用 OpenAPI 和服务端订阅。

## 架构设计

[车云通信平台架构设计 · 1.3 评审稿](docs/superpowers/specs/2026-12-17-aiot-architecture-design.md)

生产 Kafka 集群至少 3 个 Kafka Broker，平台 Topic 统一 3 副本、最小同步副本数 2、保留 24 小时。长期归档由企业数据平台负责。Kafka 节点数与 MQTT 接入节点数独立估算，详见设计第 5.2 节和第 9 节。

文档前三节是系统说明：决策与边界、功能架构（六个功能域与功能清单）、技术架构（技术分层与选型、组件与数据流、部署单元、部署视图）。后续各节是关键设计，涵盖纯 Java 技术栈、三个部署单元（`aiot-broker`、`aiot-platform`、`aiot-bootstrap`）、两种终端载荷格式（T-Box 厂商十六进制帧、其余终端 Protobuf）、全量采集与大包护栏、上行分级首写 Kafka、Broker 本地校时快路径、下行 QoS 0/1 与应用层重试、连接内会话与 Redis 会话目录、高水位发布防雪崩、七项首版能力和容量验证门槛。延后的设计列在文档第 10 节。当前为设计阶段，容量算例不是实测指标。

首版的协议插件以演示形式提供，用来跑通平台主链路。首款 T-Box 真实协议的调研结果单独放在[首款 T-Box 协议调研记录](docs/superpowers/specs/2026-12-18-tbox-protocol-notes.md)里，是后续详细编解码的输入，不在首版范围内。

## 实施计划

[实施路线图](docs/superpowers/plans/2026-12-17-aiot-implementation-roadmap.md)把首版拆成六份计划，每份独立交付可运行、可测试的软件，逐份生成。

| 计划 | 状态 |
| --- | --- |
| [1. `aiot-broker` 接入与上行](docs/superpowers/plans/2026-12-17-aiot-broker-access-and-uplink.md) | 已生成 |
| 2. `aiot-broker` 下行与集群治理 | 待生成 |
| 3. `aiot-bootstrap` 接入调度 | 待生成 |
| 4. `aiot-platform` 基座与上行 | 待生成 |
| 5. 下行、RRPC 与应用接口 | 待生成 |
| 6. 设备运维能力 | 待生成 |

计划 1 涵盖 MQTT 3.1.1 over TLS 接入、`CONNECT` 本地验签与吊销名单、Redis 会话目录与节点心跳、上行分级首写 Kafka、有序 `PUBACK`、本地校时和会话事件。计划里的代码已在 Java 25 + 真实 Valkey 与 Kafka 容器上跑通。
