# 部署、备份与故障排查

## 本地与生产

本地 Compose 提供两台 HTTP/WS 网关、独立 gRPC 业务服务、Worker、Kafka KRaft、MySQL、Redis、MinIO，以及一次性迁移、Kafka topic 与存储初始化。宿主机端口仅绑定 127.0.0.1，Compose 管理独立网络和数据卷。MySQL、Redis 使用镜像，MinIO 通过固定源码版本构建。

MinIO 的官方源码说明已改为 source-only，仓库目前已归档：[官方仓库](https://github.com/minio/minio)。生产可使用有维护支持的 S3 兼容服务，通过环境变量配置端点、凭据和 bucket。MinIO 本地源码构建不代表获得持续安全维护服务；生产选型需考虑其维护状态。

可复现的构建入口：

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
# 标准多阶段 Docker 构建：
docker compose build
docker compose up -d
# 或使用主机 Go 构建、scratch 打包，不依赖拉取 Go 基础镜像：
./scripts/build-local-images.sh
docker compose up -d --no-build
```

源构建依赖 GitHub 和 Go module proxy 可访问。go.sum 固定和验证 Go 模块；MinIO 固定 commit，构建脚本拒绝错误的源码版本。API 与 MinIO 镜像以非 root UID 65532 运行。部署前在自己的镜像仓库固定已扫描镜像 digest，而非长期跟随浮动 tag。

## 主机调试

保留 Compose 中的 MySQL、Redis、Kafka 和对象存储。按需停止准备在宿主机启动的应用容器，避免端口冲突。以下示例将三个应用角色均切换为本地 Go 进程：

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d mysql redis kafka minio
docker compose stop api api2 business worker
source scripts/local-env.sh
go run ./cmd/harbor -mode=migrate
go run ./cmd/harbor -mode=init-storage
go run ./cmd/harbor -mode=init-kafka
```

在三个独立终端中分别启动 Business、Gateway 和 Worker。每个终端都从项目根目录加载环境变量。

**Business**

```bash
source scripts/local-env.sh
export GRPC_TLS_CA=certs/ca.crt
export GRPC_TLS_CERT=certs/server.crt
export GRPC_TLS_KEY=certs/server.key
export OUTBOX_WORKER_URL=http://127.0.0.1:9090/internal/outbox
go run ./cmd/harbor -mode=business
```

**Gateway**

```bash
source scripts/local-env.sh
export GRPC_TLS_CA=certs/ca.crt
export GRPC_TLS_CERT=certs/client.crt
export GRPC_TLS_KEY=certs/client.key
go run ./cmd/harbor -mode=api
```

**Worker**

```bash
source scripts/local-env.sh
go run ./cmd/harbor -mode=worker
```

本地网关默认监听 `http://127.0.0.1:8080`，Business 默认监听 `127.0.0.1:18090` 对应的 gRPC 端口。访问 `/readyz` 检查服务依赖。通过 GoLand 启动时，将对应角色的环境变量和 `-mode` 参数配置到运行配置中。

## 配置

| 环境变量 | 说明/默认 |
|---|---|
| GRPC_BACKEND | 网关远程业务地址；Compose 为 business:18090；网关必填 |
| GRPC_ADDR / BUSINESS_METRICS_ADDR | 业务 gRPC 默认 :18090，运维默认 :9091 |
| GRPC_SERVICE_TOKEN | Business 至 Worker 的 Outbox HTTP Bearer 认证，至少 32 字节，由 init-env.sh 生成 |
| GRPC_TLS_CERT / GRPC_TLS_KEY / GRPC_TLS_CA | Gateway 与 Business 的 mTLS 证书、私钥及信任 CA，必填 |
| GRPC_TLS_SERVER_NAME | 网关验证服务端证书的 DNS 名称，默认 business |
| KAFKA_BROKERS / KAFKA_TOPIC | Compose kafka:9092 / harbor-im.events；主机 127.0.0.1:19092 |
| KAFKA_GROUP_ID | 每个 API 节点不同且重启后稳定，Compose 为 api1/api2 |
| OUTBOX_CONCURRENCY / PUSH_CONCURRENCY | 原生消费者并发，默认4/8，范围1–64 |
| SEND_MESSAGE_BATCHING | 同会话消息聚合，默认 true；设为 false 使用单条发送事务 |
| MYSQL_DSN | 仅业务服务、Worker和初始化进程必填；网关不需要；使用 utf8mb4、parseTime 与 UTC；线上 TLS 使用 MySQL 驱动参数 |
| REDIS_ADDR / REDIS_PASSWORD | Redis 地址/密码；本地由 Compose 注入 |
| REDIS_NAMESPACE | 默认 harbor-im；同一部署所有实例一致，不同部署必须隔离 |
| LISTEN_ADDR | API 默认 :8080 |
| WORKER_METRICS_ADDR | Worker 运维 HTTP 默认 :9090 |
| ALLOWED_ORIGINS | 精确 Origin 白名单，逗号分隔；默认允许 localhost 和 127.0.0.1 的 8080、18080、18081 端口 |
| TRUSTED_PROXY_CIDRS | 默认空，不信任转发身份；仅列入自有可信反代的 CIDR，读取其 X-Real-IP |
| S3_ENDPOINT / S3_REGION | S3 端点及签名区域；支持 path-style S3；本地 us-east-1 |
| S3_BUCKET | 默认 harbor-im；测试用 harbor-test |
| S3_ACCESS_KEY / S3_SECRET_KEY | 必填；生产用仅允许该 bucket 的专用账户 |
| ACCESS_TTL / REFRESH_TTL | 默认 15m / 720h；刷新会话有效期不滑动延长 |
| RECALL_WINDOW / ADMIN_RECALL | 默认 2m / true |
| EVENT_RETENTION | 默认 24h，必须大于 0 |
| PUSH_PROVIDER | 当前支持 local；任何未实现提供方会明确启动失败 |

`.env.example` 只有占位值；`scripts/init-env.sh` 生成的 `.env` 是本地开发随机凭据，不应提交或放进镜像。生产由 Secret Manager、容器 secret 或受权限保护的环境文件注入。禁止在错误日志中记录 Authorization、密码、刷新令牌、S3 密钥或正文。

业务默认限制（群成员 500、附件 20 MiB、WS 队列 128、业务限流 1000/分钟）是保守初始值，详见 semantics；不是容量承诺。

## TLS 与反向代理

本版没有端到端加密。生产客户端必须 HTTPS/WSS，TLS 在受控 Nginx/负载均衡器终止。将域名和证书路径改为真实值后使用 `deploy/nginx.conf.example`。它保留 Upgrade、设置大于心跳间隔的读超时，并禁止公网访问 metrics/health 运维路径。证书由运维提供，仓库不附假证书或私钥。

配置 `ALLOWED_ORIGINS=https://your-client.example`。如果启用受信代理 CIDR，代理必须覆盖 X-Real-IP 为真实客户端地址，且应用端口不能被不可信机器从同一可信网段直接访问。默认不信任任何转发头，因此共享反代下登录 IP 限流按反代来源聚合；配置准确的受信代理地址后才按终端 IP 限流。

多实例共用同一 MySQL、Redis 命名空间、S3 bucket；无需 sticky session。负载均衡器可以把重连分发到另一个实例。数据服务的容灾、高可用和备份是独立部署职责，本地单节点 Compose 不等于生产 HA。

## 数据库迁移与发布

`-mode=migrate` 在专用连接上获取 MySQL GET_LOCK，按 migrations.Ordered 顺序执行内嵌 SQL，并保存各版本校验和。schema_migration_steps 记录逐语句进度；MySQL DDL 会隐式提交，因此 v2 的新增列/索引同时检查数据库元数据，允许在 DDL 已成功但进度记录未落库时恢复。重复运行迁移无副作用。已记录版本或正在执行版本的 SQL 被修改时拒绝继续，数据库版本高于程序支持版本也拒绝迁移。

当前版本为 001 原始模型 + 002 队列租约、推送 token 版本、会话活动时间和列表修订号。升级前备份并停止旧 API/Worker，使用新镜像执行迁移，再启动新服务；不要修改 001。后续新迁移添加到 Ordered，并为非幂等 DDL 编写对应的中断恢复检查。

发布顺序：备份 → 停止旧 API/Worker → 运行新版本迁移 → init-storage/检查 bucket → 启动新 API/Worker → readyz 成功后接入流量。旧 API 收到 SIGTERM 后关闭 WS、停止新请求、等待在途 HTTP 最多 10 秒，再释放数据库。Worker 退出会取消三条独立处理循环，等待它们结束；已提交的 processing 租约最迟到期后由其他 Worker 重领；外部发送可能已经成功，依赖 idempotency key 去重。

迁移需要 DDL 权限，常规业务服务/Worker 应使用单独的最小 DML 账户；网关不持有数据库凭据；本地 Compose 为方便开发用同一 harbor 账号。迁移成功后 API 就绪检查会验证当前程序要求的最新 schema_migrations 版本存在。

## 监控

API：`http://127.0.0.1:18080/metrics`、第二实例 18081；Worker：`http://127.0.0.1:19090/metrics`。必须同时抓取 Worker，投递失败计数由 Worker 产生。

- im_ws_connections：本实例连接数。
- im_slow_disconnects_total：输出队列背压断开数。
- im_message_seconds：消息业务事务延迟分布。
- im_delivery_failures_total：Outbox/通知暂时发送失败次数。
- im_queue_failed{queue}：死信任务数。
- im_queue_processing{queue}：当前租约任务数。
- im_queue_overdue_seconds{queue}：最老到期 pending 任务的逾期秒数，不包含计划内重试等待。
- im_outbox_pending：数据库 pending Outbox 数量；查询失败返回 -1。

`/healthz` 只表示进程响应，`/readyz` 检查 schema、Redis 和 bucket。应对就绪失败、Outbox 持续增长、死信增长、慢连接增长和消息 p99 报警。补充数据库监控应关注连接池/锁等待/磁盘空间和备份年龄。用户输入不进入指标标签，避免高基数泄露。

审计表记录群管理、撤销设备和代他人撤回：actor_id、action、target、时间；没有聊天正文。HTTP 请求带服务端生成的 X-Request-ID，错误 JSON 同时返回 request_id。

## 积压和死信

Worker 用短事务领取到期 pending 或已过期 processing 任务，以 SKIP LOCKED 避免争抢。30 秒租约、条件更新和 token 版本校验保护重领与取消；不持有 SQL 事务调用外部网络。Outbox Kafka 发布最多 12 次、推送最多 8 次，失败进入 failed，不无限重试。恢复依赖后，运维检查脱敏错误分类与真实依赖状态，再在可信数据库维护会话中重排：

```sql
SELECT status, COUNT(*) FROM outbox GROUP BY status;
SELECT status, COUNT(*) FROM push_jobs GROUP BY status;
SELECT id,user_id,event_seq,attempts,last_error FROM outbox WHERE status='failed' ORDER BY id LIMIT 100;
SELECT id,session_id,attempts,last_error FROM push_jobs WHERE status='failed' ORDER BY id LIMIT 100;
-- 检查后只重排仍有持久事件的 Outbox；按工单范围附加 ID 条件。
UPDATE outbox o JOIN events e ON e.user_id=o.user_id AND e.seq=o.event_seq
SET o.status='pending',o.attempts=0,o.available_at=UTC_TIMESTAMP(6),o.last_error='',o.lease_token='',o.lease_until=NULL
WHERE o.status='failed';
```

push_jobs 重排同样应限定工单 ID 范围；不要重启 invalid 设备，先让客户端重新注册有效 token。重排操作应记录维护工单；不要对整个表无审查重置状态。即使某 Outbox 死信未重排，用户仍可通过持久化事件同步恢复；超出保留期则走快照。

## 手机推送接入

`PushProvider.Send(ctx, Notification)` 是可替换接口，本地提供方真实写入可查询的 local_notifications 表。外部提供方尚未实现与配置，因此没有 APNs/FCM 成功投递声明。

接入 APNs 需要组织提供 team ID、key ID、签名私钥、bundle/topic、生产或沙箱环境；FCM 需要项目 ID 和受限服务账号/工作负载身份。将实现接到 Worker 提供方选择处，识别失效设备为 ErrInvalidDevice，临时网络故障返回可重试 error，尊重 5 秒 context，把 job_id 用作幂等键或去重键。通知 payload 只发会话/消息标识与通用提醒，不发送私聊正文。第三方是否真正展示由平台和设备决定。

## 备份与恢复

MySQL 是权威消息与同步状态。热备示例：

```bash
mkdir -p backups
chmod 700 backups
./scripts/backup-mysql.sh backups/harbor.sql
```

脚本使用 single-transaction、关闭 GTID 写入，不在命令行打印数据库密码。备份含会话摘要和私人业务数据，存放在加密、访问受控的异地存储。仅有 SQL 不包含附件。

为了得到简单可验证的一致恢复点：短暂停止 API/Worker 写入 → 导出 SQL → 使用存储产品提供的 bucket 版本化/复制或对 MinIO 数据卷做一致快照 → 记录时间/镜像版本/迁移校验和 → 恢复 API/Worker。不要在 MinIO 正写入时直接复制数据目录并声称备份一致。生产可采用 MySQL binlog PITR 与对象版本保留，但本地 Compose 没有配置异地 HA 或自动 PITR。

恢复先建立**新的隔离环境**，还原 SQL 和同一恢复点的对象数据，再运行匹配版本迁移检查、init-storage、API/Worker。例如在已经确认空白的恢复数据库里：

```bash
# 此命令会写入目标库，只在专门的恢复环境执行。
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u harbor harbor' < backups/harbor.sql
```

Redis 临时状态可丢弃，连接重建、在线状态续期；令牌会话仍来自数据库。恢复历史备份可能回退 event_seq，因此通知所有客户端清空缓存并以新快照开始，必要时撤销旧会话强制重新认证。定期演练：登录 → 历史与附件读取 → 新发送 → outbox/同步 → 撤回，记录实际 RPO/RTO。

## 故障排查

| 现象 | 检查 |
|---|---|
| readyz 503 | MySQL schema 迁移、Redis 密码、S3 端点/bucket/权限 |
| MinIO 镜像拉取失败 | 使用固定官方源码构建；不要依赖已撤下的旧镜像 |
| Go 报 VCS status 错误 | 本目录或父目录有无效 .git；构建脚本使用 -buildvcs=false |
| 消息已 ACK 但没实时显示 | 检查 Worker/Kafka/业务 RPC；用 sync.events 复核持久事件，不重新生成 client_msg_id |
| 409 idempotency_conflict | 客户端复用了同一 ID 发送不同内容 |
| 410 cursor_expired | 使用 snapshot 完整恢复，不盲目把游标设为最大值 |
| 群消息 403 | 活跃成员、角色、禁言、退出后的历史边界 |
| 私聊 403 | 好友关系或任一方向黑名单 |
| 文件 400/403 | 声明与实际长度/MIME 是否一致，归属、引用消息是否可见 |
| WS 断开 | 令牌过期/撤销、pong、64KiB 限制、输出背压、节点停机 |
| 登录 429 | 账号/IP 限流；反代是否配置正确的受信 CIDR |
| 通知不出现 | dnd/已读/在线设备延后、push_token、invalid/failed 状态；local 不会发到手机 |

不要通过清空业务表或删除数据卷解决上述问题。`docker compose down -v` 会永久移除本地数据，只在明确要销毁该环境时使用。

## Kafka 与 gRPC

详细协议、测试和升级步骤见 [Kafka/gRPC 接入](kafka-grpc.md)。Kafka 本地为单节点 KRaft、3个 topic 分区、1副本、1天提示保留，数据保存在本项目 kafka-data 卷；一次性 kafka-volume-init 只修正该卷根目录权限，broker 以 UID1000 运行。本地配置不是生产集群高可用配置。

gRPC 强制使用 TLS 1.3 双向认证，业务层仍验证原始用户访问令牌。`GRPC_SERVICE_TOKEN` 用于 Business 与 Worker 的 Outbox HTTP 认证。gRPC 和 Kafka 的主机端口仅绑定 127.0.0.1；Kafka 的 SASL/TLS 尚未接入，适用于受控开发网络。API readyz 检查业务服务、MySQL、Redis、S3，不将Kafka在线作为消息持久化的前提；Kafka故障通过队列积压和发布/消费指标观察。
