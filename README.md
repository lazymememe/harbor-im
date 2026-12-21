# Harbor IM

独立的 Go 即时通讯服务，附带浏览器聊天前端和可选的 Python 回复/润色助手。使用 MySQL 8.4、Redis、Kafka、gRPC、WebSocket/HTTP、S3 兼容私有对象存储；本地 MinIO 从固定官方源码构建。与任何电商项目无依赖关系。

本项目使用 MySQL 消息事务链路，Compose 启动 HTTP/WebSocket 网关、独立 gRPC 业务服务、Worker 与 Kafka。网关通过 gRPC 调用业务事务，Worker 将 Outbox 事件发布到 Kafka，各 API 节点分别消费；MySQL 事件流负责断线恢复。接入说明与验证见 [Kafka/gRPC](docs/kafka-grpc.md)。网关不持有数据库连接；业务调用统一走 gRPC，事件通知统一走 Kafka。

版本分离与数据库兼容说明见 [项目版本说明](docs/project-versions.md)。

## 快速学习

优先阅读 [快速学习指南](docs/quickstart-learning.md)：用 30–60 分钟跑通演示、跟踪一条消息、理解四种 ID 和事务边界，再按顺序阅读代码。

本轮改进及接口兼容变化见 [1.1 升级说明](docs/upgrade-1.1.md)。

## 启动

需要 Go 1.27、Docker Engine + Compose、Git、OpenSSL，Linux 还需要 `acl`（提供 `setfacl`）。在克隆后的项目根目录执行：

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d --build
curl --fail http://127.0.0.1:18080/readyz
go run ./cmd/demo
```

已有本地镜像时可以使用 `docker compose up -d --no-build`。如果 Docker 基础镜像拉取不可用、但主机 Go 可用：

```bash
./scripts/build-local-images.sh
./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d --no-build
```

MinIO 社区版已转为源码分发，不能依赖旧 `minio/minio` 镜像仍可拉取。构建固定在官方 commit `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a`，详见 [部署说明](docs/deployment.md)。

| 服务 | 本机地址 |
|---|---|
| API 1 / API 2 | `127.0.0.1:18080` / `127.0.0.1:18081` |
| 网页聊天 | [127.0.0.1:18080/chat](http://127.0.0.1:18080/chat) |
| gRPC 业务服务 / 运维 | `127.0.0.1:18090` / `127.0.0.1:19091` |
| Kafka（本机开发） | `127.0.0.1:19092` |
| WebSocket | `/v1/ws`，连接后第一帧认证 |
| OpenAPI | `/openapi.json`，或 [JSON 文件](api/openapi.json) |
| MySQL / Redis | `127.0.0.1:13316` / `127.0.0.1:16389` |
| MinIO S3 / Console | `127.0.0.1:19010` / `127.0.0.1:19011` |

网页聊天由网关与 API 同源提供。使用旧镜像的本地环境可运行 `docker compose up -d --build business api api2` 更新页面与会话接口。通过其他域名访问时，将页面的完整来源加入 `ALLOWED_ORIGINS`，以便浏览器建立 WebSocket 连接。

`.env` 由脚本生成随机开发凭据，权限 0600，不进入版本库。**不要将本地 Compose 的管理端口暴露到公网**。退出环境使用 `docker compose down`，默认保留数据卷。

## 已实现的功能

- 网页聊天前端：登录或注册后可查找用户、处理好友申请、发起私聊、创建群和邀请好友。会话支持实时刷新、未读、历史翻页、关键词搜索、引用、撤回和附件收发。助手启用后可直接在输入框旁生成或润色草稿。静态页面由 Go 网关提供，构建时无需 Node。

- 可选 Python 对话助手：输入框为空时参考近期聊天生成三个回复；有草稿时生成三个润色版本。选择候选填入输入框，用户确认后发送。配置、接口和演示页见 [智能回复与润色](docs/assistant.md)。

- 注册、登录、刷新轮换、退出、bcrypt 密码哈希；设备/会话查询、撤销、踢下线；资料和头像；登录限流。
- 用户搜索、好友申请/同意/拒绝/删除/备注、双向黑名单约束。
- 单聊唯一化、群聊、会话分页、置顶、免打扰、隐藏、个人历史清空、精确未读数。
- 群创建/解散、邀请/申请/审批、退出/移除、三种角色、转让、名称/公告、全员/个人禁言。
- 文本、图片、文件、录音文件、引用、@成员/@全体；历史游标、撤回、个人删除、按当前权限过滤的会话内搜索。
- 会话消息序号、内容指纹幂等、事务 Outbox、用户事件流、默认保留同步事件 24 小时、过期快照恢复。
- WebSocket 心跳、连接限额、过期/撤销处理、有限队列、慢连接断开；多设备、跨实例、断线补拉；私密的近似在线状态。
- 单聊设备送达/用户已读、群成员读游标和已读人数，无逐群消息×成员的回执表。
- 真实 S3 上传下载、内容类型/大小/归属/访问控制、私有对象、24 小时未引用附件清理。
- 持久化设备通知任务、去重、退避重试、失败记录、无效设备停用、可替换提供方；本地通知可通过 API 查询验证。
- 请求关联 ID、结构化日志、健康/就绪、Prometheus 指标、敏感操作审计、迁移校验、优雅停机。

Worker 使用固定数量的原生 goroutine 分别消费 Outbox 和通知，默认并发 4/8，可通过 `OUTBOX_CONCURRENCY`、`PUSH_CONCURRENCY` 设置（1–64）。选型过程与历史性能对比见 [Worker 并发验证](docs/worker-performance.md)。

Compose 默认启用 Outbox 直接投递：业务事务同时写入首次租约，提交后通过有界队列将任务 JSON 发给独立 Worker，正常路径无需重新查询 Outbox；队列满或投递失败由原有租约扫描恢复。配置及限制见 [Kafka/gRPC](docs/kafka-grpc.md)，局部前后性能对比见 [直接投递测试](docs/evidence-outbox-direct-20261128/RESULTS.md)。

5000 在线、每秒200条、固定12000条消息的真实链路P95/P99历史对比见 [5000在线测试](docs/evidence-outbox-5000-20261128/RESULTS.md)，复现脚本为 `bash scripts/test-outbox-5000.sh direct`。

收件人取得正文 P99 ≤ 50ms 的优化、完整复测和资源记录见 [正文延迟优化验证](docs/evidence-p99-50ms-20261128/RESULTS.md)。使用 `BENCH_BODY_P99_MS=50 bash scripts/test-outbox-5000.sh direct` 同时检查消息完整性及延迟预算；测试会使用独立依赖并在结束后清理，保留主机可用内存保护。

500 人群写入对照可分别运行 `bash scripts/test-outbox-5000.sh group-hot` 和 `bash scripts/test-outbox-5000.sh group-spread`。两种场景均每 320 ms 并发发送 8 条，共 200 条；前者集中到一个群，后者均分到四个成员互不重叠的群。输出包含持久化 ACK 分位数、MySQL 累计行锁等待时间、事件和 Outbox 行数。群成员均离线，此场景衡量写入性能。私聊收件人正文的 15 ms 验收可用 `BENCH_BODY_P99_MS=15 bash scripts/test-outbox-5000.sh direct`。本次私聊同机基线为 49.105 ms，优化后两轮分别为 37.550 ms 和 38.317 ms。详见[私聊和群聊压测记录](docs/message-latency-20261130.json)。

业务规则和接口边界见 [业务语义](docs/semantics.md)，不要把服务端 ACK 当作设备送达或用户已读。

## 验证与开发

```bash
make fmt
make vet
make test                 # 单元测试 + race；没有依赖配置时明确 SKIP 集成测试
make distributed          # 真实 Kafka + gRPC + 双网关 + 故障恢复/race
make integration          # 真实 MySQL/Redis/MinIO + WebSocket E2E + race
make demo                 # 两个用户、两个 API、多设备、私聊/群聊、补拉/撤回
./scripts/test-node-failure.sh  # 仅杀掉本项目 api2，验证恢复并自动重启
make load                 # 默认 300 次发送，8 个并行 HTTP 请求，输出实际测量 JSON
```

集成测试仅重置专用 `harbor_test` 数据库；开发数据在 `harbor`。Redis 测试使用独立命名空间，文件用 `harbor-test` bucket。测试脚本绝不操作其他 Compose 项目。

主机调试：

```bash
source scripts/local-env.sh
go run ./cmd/harbor -mode=migrate
go run ./cmd/harbor -mode=init-storage
go run ./cmd/harbor -mode=init-kafka
# 分别在不同终端加载相同环境，再启动各角色：
go run ./cmd/harbor -mode=business
go run ./cmd/harbor -mode=api
go run ./cmd/harbor -mode=worker
# 主机调试前先停止 Compose 中的对应应用角色，避免监听端口冲突。
# 详细配置见 docs/kafka-grpc.md；缺失 gRPC/Kafka 配置会明确启动失败。
```

## 目录

```text
cmd/harbor        API、Worker、迁移、存储初始化、清理入口
cmd/demo          不需要前端的完整演示
cmd/load          可重复的真实 HTTP 压测
internal/im      Gateway（无SQL）与 Service（业务事务/Worker）
  config.go      配置加载与校验
  auth.go / account.go 身份验证、会话与设备
  relationships.go / conversations.go / groups.go
  commands_*.go / models.go / send_message.go / messages.go / sync.go
  operation_transport.go / gateway_commands.go / rpc_commands.go
  gateway.go / rpc.go / kafka.go / file_transfer.go
  files.go / queue.go / worker.go / migrate.go
  http.go / http_routes.go / http_middleware.go / http_requests.go
  http_account.go / http_messages.go / http_groups.go / http_*.go
  websocket.go / routes.go
internal/client  CLI 使用的 HTTP/WS 客户端
assistant        Python/FastAPI 回复与润色服务、模型适配及测试
migrations       内嵌、带校验和的 MySQL 迁移
api              OpenAPI 3.1 文档；api/rpc 为 protobuf 协议与生成代码
scripts          环境初始化、测试、OpenAPI 生成、镜像构建
deploy           应用镜像与 MinIO 固定源码镜像
docs            架构、语义、协议、部署、验收和原始证据
```

## 交付边界

这是面向明确功能范围的初始完整后端，附带助手功能的轻量对话演示页；不包含完整客户端、实时音视频、端到端加密、反垃圾/内容审核、密码找回、手机号/邮箱验证及第三方登录。外部 APNs/FCM 手机推送**未接通**；本地适配器不是手机推送。接入方法见部署文档。

本地验证不能证明生产容量或高可用性。实际运行结果、已验证范围和未验证场景见 [本轮验收记录](docs/verification-1.1.md)。


代码风格、开发工具安装和检查命令见 [CONTRIBUTING.md](CONTRIBUTING.md)。
