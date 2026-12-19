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
| `max-in-flight-per-session` | | `64` | 单连接 QoS 1 确认窗口上限（Actor 层），超出以 `PROTOCOL_ERROR` 断开。传输层另按级别限制在途条数与字节，准入失败时 QoS 1 以 `PERSIST_FAILED` 断开。 |
| `qos0-rate` / `qos0-burst` | | `200` / `200` | 单连接 QoS 0 的 token-bucket 速率与突发上限，超出直接丢弃并计数。 |
| `heartbeat-interval` / `heartbeat-ttl` | | `5s` / `15s` | 节点心跳的刷新间隔与过期时间。 |
| `sync-interval` | | `2s` | 从 Redis 同步 JWT 公钥与吊销名单的间隔，即吊销生效的最大延迟。 |
| `grpc-port` | | `9090` | 平台到 Broker 的 gRPC 端口（投递、核查、强制断连）。 |
| `advertised-grpc-address` | | 空 | 写入 Redis 供其他节点发现本节点 gRPC 的地址；为空时用 `mqtt-host:grpc-port`。 |
| `max-connections` / `max-connect-rate-per-second` | | `50000` / `1000` | 自保护的连接数与建连速率阈值，超限拒绝新 CONNECT（`0x03`）。 |
| `max-off-heap-bytes` | | `1073741824` | Netty 堆外内存阈值，超过就绪探针失败。 |
| `drain-rate-per-second` | | `200` | 停机时每秒断开的存量连接数。 |
| `reconcile-batch-size` / `reconcile-interval` | | `512` / `250ms` | 目录补偿每批条数与调度间隔。 |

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

轮换顺序：先发布新公钥，等待一个 `sync-interval`，Bootstrap 再切换签发私钥；旧公钥在旧 JWT 全部过期后用 `HDEL` 删除。Hash 被清空时 Broker 保留内存中已有的公钥（防止 Redis 丢数据导致全网锁死），因此**紧急吊销签名密钥时不能清空整个 Hash**：先发布替代 `kid`，再删除泄露的 `kid`，不要留下空 Hash。

吊销（分值填该凭据最晚的过期时间，过期后可删除）：

```bash
redis-cli ZADD aiot:jwt:revoked 1798000000000 e:tbox-017
redis-cli ZREMRANGEBYSCORE aiot:jwt:revoked -inf "$(date +%s%3N)"
```

清理命令删掉最后一个过期成员时 Redis 会删除整个键；Broker 会保留尚未到期的吊销、丢弃已过期的，不会让过期吊销永久生效。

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
| `0x02` 标识符被拒 | Client ID 为空，或 Keep Alive 超出允许范围，或请求了受控子集不支持的特性（遗嘱、持久会话） | 修正参数 |
| `0x03` 服务不可用 | 会话目录（Redis）不可用或超时 | 退避后重连 |
| `0x04` 用户名或密码错误 | 未携带 JWT、JWT 无法解析、算法或签名不对、已过期 | 重新向 Bootstrap 换票 |
| `0x05` 未授权 | 凭据已吊销，或 Client ID 与 JWT 的 `sub` 不一致 | 重新向 Bootstrap 换票 |
| `0x01` 协议版本不可接受（MQTT 5 客户端收到 `0x84`） | 协议版本不是 3.1.1 | 改用 MQTT 3.1.1 |

被拒绝的建连不产生会话事件。已建立的连接断开时，下线事件携带原因码：`NORMAL_DISCONNECT`、`KEEPALIVE_TIMEOUT`（读空闲超过 1.5 倍 Keep Alive）、`SUPERSEDED`（被同一终端的新连接抢占）、`PROTOCOL_ERROR`（QoS 2、重复 `CONNECT`、超长报文，或单连接未确认的 QoS 1 超过上限）、`NOT_AUTHORIZED`（发布到自己命名空间之外）、`PERSIST_FAILED`（Kafka 首写失败或超时，或连接自身窗口到高水位后超过准入超时）、`CONNECTION_LOST`、`BROKER_SHUTDOWN`。`FORCED`、`DRAINING`、`NODE_FAILED` 留给后续计划。节点级额度到高水位时 Broker 只暂停该连接读取，额度回落后自动恢复，不以此断开连接。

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

## 11. 下行投递、集群治理与指标

- **gRPC 控制面**：平台调用 `DeliverDownlink`、`QueryDelivery`、`ForceDisconnect`。三个请求都携带完整归属快照 `Owner(nodeId, bootId, connectionId, epoch)`，任一不符即 `NOT_SENT` 或空操作；Broker 不会操作不属于该快照的连接。
- **投递结果**：QoS 1 在 MQTT `PUBACK` 后记录 `PUBACKED`；QoS 0 只记录 `SENT_UNCONFIRMED`；断连时未确认的在途投递记录 `UNACKED_ON_DISCONNECT`。结果写入 `aiot.ingress.control.v1`，记录头 `kind=delivery`。
- **去重与查询**：同一 `deliveryId` 只投递一次，重复请求返回首次结果；Broker 重启后缓存丢失，`QueryDelivery` 返回 `UNKNOWN`。
- **跨节点踢线**：新连接注册时若目录显示旧归属在其他节点，Broker 通过 `aiot:node:{nodeId}:addr` 找到旧节点并异步发送 `ForceDisconnect`。
- **自保护**：连接数、建连速率、堆外内存、Kafka 在途四个阈值独立判断；任一超限时不接受新 CONNECT。就绪探针 `/actuator/health/readiness`（管理端口 `9091`）包含 `brokerReadiness`，任一阈值超限返回 DOWN；指标经 `/actuator/prometheus` 暴露。
- **停机排空**：停止接入后按 `drain-rate-per-second` 分批向存量会话发送 `BROKER_SHUTDOWN`，再关闭 Netty、Kafka 与 Redis。
- **目录核对**：节点心跳丢失或 Redis 恢复后，只读取目录核对本地会话；归属不符或目录缺失时断开本地会话，不覆盖目录。
- **指标**：`aiot.broker.connections`、`aiot.broker.kafka.inflight`、`aiot.broker.downlink.results{outcome}`、`aiot.broker.disconnects{reason}`；标签只用低基数维度，禁止使用 `endpointId`。

## 12. 接入调度（aiot-bootstrap）

- **mTLS 在入口 LB 终止**：LB 校验客户端证书链与吊销状态，剥离终端自带的 `X-Endpoint-Id`、`X-Client-Cert-Serial`，再注入校验后的值。Bootstrap 只接受来自 LB 的请求，不得暴露公网。
- **换票**：`POST /v1/bootstrap/endpoint`，身份取自 `X-Endpoint-Id`；设备不存在或已禁用返回 403，数据库不可用且缓存失效返回 503。响应包含 `lbHosts`、`jwt`、`ttlSeconds`、`keepAliveSeconds`、`retryAfterMs`、`jitterMs`。
- **JWT**：ES256，`exp` 为 24 小时 ± 2 小时抖动；`kid` 与公钥发布到 Redis `aiot:jwt:keys`，Broker 通过 `JwtKeyRefresher` 加载。
- **配置**：`AIOT_ENTRY_HOSTS`、`AIOT_JWT_KID`、`AIOT_JWT_PRIVATE_KEY`、`AIOT_JWT_PUBLIC_KEY`（Base64 DER）、`AIOT_REDIS_URI`、`AIOT_DB_URL`。管理端口 `9092`。
- **缓存**：设备档案本地缓存默认 30 秒；数据库短暂不可用时使用未过期缓存，不阻断已缓存设备换票。
