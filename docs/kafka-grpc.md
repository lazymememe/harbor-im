# Kafka 与 gRPC 接入

Compose 默认使用两个 HTTP/WebSocket 网关、一个独立 gRPC 业务服务、独立 Worker 和 Kafka。客户端 HTTP/WS 协议不变，数据库 schema 不变；Worker 仍使用固定数量原生 goroutine（Outbox 4、通知 8）。

## 实际调用链

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as HTTP/WS 网关
    participant B as gRPC 业务服务
    participant D as MySQL
    participant W as Outbox Worker
    participant K as Kafka
    participant G as API A/B 独立消费组
    C->>A: 发送命令与用户 token
    A->>B: protobuf SendMessage（mTLS + 原始用户 token）
    B->>D: 同事务验证权限、写消息、事件、Outbox
    D-->>B: COMMIT
    B-->>A: 持久化结果
    A-->>C: server_received
    alt 配置了直接投递
        B->>W: 提交后发送任务 JSON（首次租约已随 Outbox 提交）
    else 扫描到待重试或过期租约
        W->>D: 领取租约，提交领取事务
    end
    W->>K: 按用户键发布事件提示，等待 ACK
    W->>D: 匹配 lease_token 标记 done
    K->>G: 每个节点均接收提示
    G->>B: 按用户游标拉取持久化事件
    B->>D: 检查当前权限并读取 events
    B-->>G: 按序事件
    G-->>C: WebSocket 事件
```

### gRPC

- 协议在 `api/rpc/business.proto`，生成代码已提供。发送消息和同步事件使用明确的 SendMessage、SyncEvents RPC；注册、登录、历史、群管理和设备等暂通过 Execute 调用。Authenticate 和 Ready 分别处理连接认证与就绪检查。
- SendMessage 请求和 ACK、SyncEvents 的游标/事件列表均为明确的 protobuf 字段，ID保持int64。同步事件的动态 data 和其余管理/查询结果仍用JSON，解码保留整数精度；尚未重写所有业务 DTO。通用 Execute 明确拒绝上述高频操作，避免同时维护两套RPC协议。
- 独立 `-mode=business` 进程执行具名 Service 方法：写操作保留 MySQL 事务与事务内鉴权；只读身份查询、空同步和单条正文读取使用实时授权查询。用户身份来自原始访问令牌，网关不能以 user_id 或角色替代用户鉴权。
- Gateway 与 Business 使用 TLS 1.3 双向认证，Business 校验客户端证书，Gateway 校验服务端证书。调用传递 context，服务端最长15秒；RPC 接收/响应最大8MiB，输入命令最大64KiB。内部错误不返回数据库详情。
- 业务 Fault 保留原 HTTP 状态/错误码；传输失败映射503、超时504。配置远端后，不会静默回退本地执行。
- Gateway 类型没有SQL连接，Compose网关不注入MYSQL_DSN。附件字节由网关代理S3，附件状态/权限及失败重置通过业务RPC检查。网关仅保留协议、连接、Redis限流/在线及对象字节代理。

### 只读链路与实时鉴权

- 应用连接显式设置会话隔离级别为 `REPEATABLE-READ`，保证这些单语句读取具有一致读视图，不依赖数据库全局默认值。真实依赖回归会在隔离测试数据库将全局默认降为 `READ-UNCOMMITTED` 后验证应用会话仍使用该隔离级别。
- 空的 `sync.events` 在一个 SQL 读视图中检查会话撤销/过期和用户事件游标，不再为无事件结果执行三个SELECT和显式事务。有待发事件时仍在一致快照中读取事件。
- 默认 `SYNC_LOOKUP_BATCHING=true`：业务实例用两个固定处理协程合并同时到达的会话/游标查询；有界队列1024，每批最多128个请求，收集窗口1ms，共享SQL超时2秒。每批都查询当前数据库，不缓存鉴权结果。单个调用取消不会取消同批其他用户；排队调用也受自己的context限制。设为false可回退逐次查询。
- `message.get` 用单条SQL读取当前会话、会话状态、成员身份、历史边界、个人删除记录及正文，它们共享同一读视图。保持原401/403/404优先级，不返回内部授权标记或指纹。`sync.snapshot`等多表快照仍使用原事务。
- 独立Authenticate为只读实时查询；写操作仍调用事务内的鉴权并保留锁。令牌刷新、会话撤销、过期、退群、清空历史及个人删除继续生效。
- `im_sync_lookup_tasks_total`/`im_sync_lookup_batches_total`可观察实际合批；`im_kafka_hint_age_seconds`区分Kafka通知滞留与同步RPC、WebSocket写队列耗时，跨节点解读要求时钟同步。

### Kafka

- 每个 Kafka 客户端拥有独立的生产端 metadata transport。显式创建 topic 后，初始化等待分区 leader 就绪再返回，避免共享旧 metadata 或 topic 尚未就绪导致首次发布失败。
- Compose 的业务服务默认通过 `OUTBOX_WORKER_URL=http://worker:9090/internal/outbox` 直接投递已提交任务。JSON 包含 namespace、租约令牌、user_id 和 cursor；Worker 直接发布 Kafka，按 `(user_id,event_seq)` 和租约令牌更新完成状态，不查询任务内容。
- 首次租约随消息/事件/Outbox 事务一起写入（`processing`、attempts=1、30秒租约），成功提交后才进入发送队列。事务回滚或提交报错不直接投递；提交结果不确定但实际已落库的任务仍能扫描恢复。
- 业务进程发送队列最多64批，每批最多64条，发送并发为 `OUTBOX_CONCURRENCY`；队列满不阻塞发送请求、不额外创建任务 goroutine。Worker 的直接投递处理并发也受该配置限制，单次请求最多16KiB、总处理超时5秒、Kafka发布超时3秒。请求须使用现有 `GRPC_SERVICE_TOKEN` 做 Bearer 认证；不会跟随重定向。
- 队列满、业务进程退出、Worker不可达或完成写入失败时，原扫描路径在租约过期后恢复。Kafka明确发布失败则将首次任务转为pending，2秒后重试；后续仍沿用原来的最多12次尝试、指数退避和失败记录。旧直接投递即使迟到，也不能覆盖已被重新领取的租约；可能重复的提示仍按至少一次处理。
- 直接投递加速的是通知任务，不改变服务端 ACK 的持久化语义。MySQL事件流和WebSocket每秒补拉继续保留。设置空的 `OUTBOX_WORKER_URL` 可使用纯扫描模式；Compose支持在 `.env` 写入 `OUTBOX_WORKER_URL=` 关闭。主机业务进程可配置 `http://127.0.0.1:9090/internal/outbox`（默认Worker监听端口）。Worker可先于或晚于业务进程启动，无需互相依赖启动顺序。
- HTTP入口与Worker运维端口共用监听器，仅供受控内部网络使用；部署到不可信网络时应为该HTTP链路提供TLS代理。网关不安装此入口，业务服务运维入口也不安装。

- `github.com/segmentio/kafka-go v0.4.49`，真实生产/消费；发布批次最大收集等待1ms，Outbox 发布成功等到 RequireAll ACK 后才标记完成。失败保留数据库重试，最多12次；未知发布结果可能重发，因此是至少一次。
- 提示只含 namespace、user_id、cursor，不包含正文、访问令牌或附件URL。按 namespace:user_id 分区，三个分区；多个发布者可能乱序，客户端仍按 MySQL 事件游标读取。
- Compose 的 `KAFKA_GROUP_ID` 分别为 `api1` 与 `api2`，实际消费组带 Redis 命名空间前缀（默认 `harbor-im.api1` 与 `harbor-im.api2`）。每个 API 节点必须有独立且稳定的 KAFKA_GROUP_ID，同组会分摊分区，不能保证各节点都被唤醒。
- 消费流程是 FetchMessage → 校验/本地唤醒 → CommitMessages，派发后加入提交队列，每100ms合并提交offset，避免每条提示都串行等待协调器往返。进程退出前未提交的位置可在重启后重放，重复提示不会创建持久化事件；权威恢复游标仍在MySQL。无效或其他命名空间的记录忽略并提交。
- Kafka 并未替代 MySQL 聊天历史或用户事件流。订阅失败时，每个 socket 仍每秒经业务服务补拉；Kafka 离线不阻止消息事务提交。业务服务离线则返回明确错误。
- Redis 仅用于限流和在线状态。已移除 Redis 事件发布路径，Kafka 是唯一事件通知通道；未配置 broker 或 topic 会明确启动失败。

## 启动与配置

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
# 已更新本地镜像时
docker compose up -d --no-build
# 新机器按 README 构建，或运行 docker compose up -d --build
curl --fail http://127.0.0.1:18080/readyz
curl --fail http://127.0.0.1:18081/readyz
curl --fail http://127.0.0.1:19091/readyz
go run ./cmd/demo
```

已有 .env 会补入缺失的 GRPC_SERVICE_TOKEN，其余凭据保留。不要把 .env 放进镜像或源码。新增服务 business、kafka、kafka-volume-init、init-kafka；Kafka topic 由显式初始化命令创建，不依赖运行时自动创建。主机启动同样需要独立业务服务与Kafka，不再提供本地执行模式。普通构建不需要 protoc；变更协议时使用 `make proto`，需要 protoc 及 Go/gRPC 生成插件。

| 配置 | Compose / 主机调试 |
|---|---|
| GRPC_BACKEND | 网关 business:18090；主机 127.0.0.1:18090；必填 |
| GRPC_ADDR | 业务服务监听 :18090 |
| GRPC_SERVICE_TOKEN | Business 与 Worker 的 Outbox HTTP 认证，至少32字节 |
| GRPC_TLS_CERT / GRPC_TLS_KEY | 必填，本进程的 mTLS 证书与私钥 |
| GRPC_TLS_CA | 双方信任的 CA，必填 |
| KAFKA_BROKERS | kafka:9092 / 127.0.0.1:19092 |
| KAFKA_TOPIC | harbor-im.events |
| KAFKA_GROUP_ID | api1、api2；每个网关不同且重启后稳定 |
| BUSINESS_METRICS_ADDR | 默认 :9091，Compose 主机19091 |

本地 gRPC 和 Kafka 使用受控 Docker 开发网络及 loopback 主机端口。Kafka 为单节点 KRaft、1副本、提示保留1天，未实现生产 SASL/TLS、高可用或灾备；gRPC 使用 TLS 1.3 双向认证。业务服务目前单实例，不宣称服务层高可用。API readyz 检查业务服务/MySQL/Redis/S3，不以Kafka在线为持久化成功前提。

## 验证与诊断

```bash
make test
make vet
make integration
make distributed
./scripts/test-node-failure.sh
```

基础集成覆盖原有业务；distributed 使用专用 harbor_test、随机 topic/namespace，验证真实 gRPC/Kafka、两个独立消费组、重启与重复通知、发布失败后重试、两个网关的实际Kafka消费、消费者不可达时数据库补拉、附件和业务服务不可用时禁止本地回退。测试会清理专用 harbor_test，不操作 harbor 开发数据。topic 的消息保留1天，测试 topic 元数据需在不再使用时由运维清理。

新增指标：网关 `im_kafka_consumed_total`，Worker `im_kafka_published_total/im_kafka_errors_total`，业务服务 `im_rpc_requests_total`；结合已有队列 pending/processing/failed 判断恢复情况。通用计数器在各角色注册；数据库队列指标只在业务服务/Worker暴露，网关不查询数据库。发布ACK、消费次数与用户送达/已读是不同语义。

当前职责收拢与验证见 [网关职责重构](verification-gateway.md)。初次接入记录见 [Kafka/gRPC 验证](verification-kafka-grpc.md)，其运行模式描述以当时版本为准。此前 Worker 选型性能数据是接入前的历史记录，不作为新拓扑性能结果。

参考：[gRPC Go](https://grpc.io/docs/languages/go/basics/)、[gRPC metadata](https://grpc.io/docs/guides/metadata/)、[kafka-go](https://github.com/segmentio/kafka-go)。

HTTP 调用具名 Gateway 方法，参数是操作专属 Command。高频发消息和同步继续走专用 protobuf RPC；其他操作沿用 Execute 的网络信封，但只在 RPC 接收边界按 operation 解码对应 Command 并调用具名方法。该兼容信封不是业务层入口，Service/Gateway 均没有万能 Execute 或 Input。


### gRPC mTLS 本地配置

网关与 Business 强制使用 TLS 1.3 双向认证。Business 接受客户端 SAN 为 service-a 的证书。
GRPC_TLS_SERVER_NAME 默认 business，服务端证书需要包含 DNS:business。
首次克隆后执行 `./scripts/init-certs.sh` 生成开发 CA 和客户端、服务端证书，脚本保留现有证书。Compose 将本地 certs 下的 CA 和各进程证书只读挂载。两个开发网关共用 client 证书。
Linux 上容器以 UID 65532 运行，生成或替换私钥后执行：

```bash
setfacl -m u:65532:r certs/server.key certs/client.key
```

主机运行时，先加载 scripts/local-env.sh，再为 Business 设置 GRPC_TLS_CA=certs/ca.crt、
GRPC_TLS_CERT=certs/server.crt、GRPC_TLS_KEY=certs/server.key。
网关使用相同 CA，以及 certs/client.crt 和 certs/client.key。
证书路径相对于进程工作目录。更新证书后重启相关进程以重新加载并建立连接。
当前证书轮换由运维执行，自动签发及热加载需要另外接入。
