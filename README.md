# AIoT 车云通信平台

面向 T-Box、充电桩和换电站的双向信令与设备运维平台。终端通过自研 MQTT Broker 接入，业务应用使用 OpenAPI 和服务端订阅。

## 架构设计

[车云通信平台架构设计 · 1.1 评审稿](docs/superpowers/specs/2026-12-17-aiot-architecture-design.md)

文档涵盖纯 Java 技术栈、二进制全量采集与压缩护栏、上行分级首写 Kafka、Broker 本地校时快路径、下行 QoS 0/1 与跨进程控制面、PostgreSQL 去热写、高水位发布治理、七项首版能力和容量验证门槛。当前为设计阶段，容量算例不是实测指标。
