# AIoT 车云通信平台

面向 T-Box、充电桩和换电站的双向信令与设备运维平台。终端通过自研 MQTT Broker 接入，业务应用使用 OpenAPI 和服务端订阅。

## 架构设计

[车云通信平台架构设计 · 1.2 评审稿](docs/superpowers/specs/2026-12-17-aiot-architecture-design.md)

文档涵盖纯 Java 技术栈、三个部署单元（`aiot-broker`、`aiot-platform`、`aiot-bootstrap`）、二进制全量采集与压缩护栏、上行分级首写 Kafka、Broker 本地校时快路径、下行 QoS 0/1 与应用层重试、连接内会话与 Redis 会话目录、影子上报的设备签名、高水位发布防雪崩、七项首版能力和容量验证门槛。V1.2 收窄了首版实现范围，被延后的设计列在文档第 9 节。当前为设计阶段，容量算例不是实测指标。

## 实施计划

[Phase 1：最小技术 PoC 与 `aiot-broker` 单节点内核实施计划](docs/superpowers/plans/2026-12-17-aiot-poc-and-broker-foundation.md)

涵盖 Java 25 + Spring Boot 4.0 + Netty 4.2 + Apache Pekko Typed 2.0 多模块骨架、UUIDv7、压缩炸弹护栏、上行三级分流、有序 PUBACK 屏障、非阻塞日志及 Linux/JVM 调优基线。
