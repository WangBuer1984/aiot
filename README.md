# AIoT 车云通信平台

面向 T-Box、充电桩和换电站的双向信令与设备运维平台。首版供单企业内部使用，终端通过自研 MQTT Broker 接入，业务应用分别授权使用 OpenAPI 和服务端订阅。

## 架构设计

[车云通信平台架构设计 · 1.4 评审稿](docs/superpowers/specs/2026-12-17-aiot-architecture-design.md)

生产 Kafka 集群至少 3 个 Kafka Broker，平台 Topic 统一 3 副本、最小同步副本数 2、保留 24 小时。长期归档由企业数据平台负责。Kafka 节点数与 MQTT 接入节点数独立估算，详见设计第 5.2 节和第 9 节。

前三节介绍六个功能域、技术选型和三个部署单元：`aiot-bootstrap` 接入调度，`aiot-broker` 设备通信，`aiot-platform` 协议转换、设备运维与应用开放。V1.4 重点评审上行版本绑定与分级背压（第 4、5 节）、派发中断与迟到结果（第 6 节）、连接身份与连接记录（第 7、8 节）。容量算例不是实测指标。

首版的协议插件以演示形式提供，用来跑通平台主链路。首款 T-Box 真实协议的调研结果单独放在[首款 T-Box 协议调研记录](docs/superpowers/specs/2026-12-18-tbox-protocol-notes.md)里，是后续详细编解码的输入，不在首版范围内。

## 实施计划

[实施路线图](docs/superpowers/plans/2026-12-17-aiot-implementation-roadmap.md)包含契约评审和六份实施计划。计划 2、3 可并行；计划 4 依赖计划 3 的数据库迁移。每阶段单独验收。

| 计划 | 状态 |
| --- | --- |
| 0. 架构基座与公共契约 | 见路线图，待评审 |
| [1. `aiot-broker` 接入与上行](docs/superpowers/plans/2026-12-17-aiot-broker-access-and-uplink.md) | 已重新生成，待评审 |
| [2. `aiot-broker` 下行与集群治理](docs/superpowers/plans/2026-12-19-aiot-broker-downlink-and-cluster.md) | 已实现，待评审 |
| [3. `aiot-bootstrap` 接入调度](docs/superpowers/plans/2026-12-19-aiot-bootstrap.md) | 已实现，待评审 |
| [4. `aiot-platform` 基座与上行](docs/superpowers/plans/2026-12-19-aiot-platform-foundation.md) | 已生成，待评审 |
| 5. 下行、RRPC 与应用接口 | 待生成 |
| 6. 设备运维能力 | 待生成 |

计划 1～3 已实现：Broker 接入与上行、下行与集群治理、Bootstrap 接入调度，均含 Java 25 代码、容器测试与运行手册。计划 4～6 待生成。临时工程验证不代表实机兼容性或生产集群压测已完成。
