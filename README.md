<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="api/chat/harbor-logo-dark.png">
    <img src="api/chat/harbor-logo.png" width="360" alt="Harbor IM">
  </picture>
</p>

<h1 align="center">Harbor IM</h1>

<p align="center">中文 · <a href="README.en.md">English</a></p>

<p align="center">基于 Go、gRPC 与 Kafka 的即时通信系统，支持可靠消息投递、多设备同步与 Web 聊天。</p>

<p align="center">
  <a href="https://github.com/lazymememe/harbor-im/actions/workflows/delivery.yml">
    <img src="https://github.com/lazymememe/harbor-im/actions/workflows/delivery.yml/badge.svg" alt="CI">
  </a>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#性能测试">性能测试</a> ·
  <a href="#开发与测试">开发与测试</a> ·
  <a href="#项目文档">项目文档</a> ·
  <a href="#许可证">许可证</a>
</p>

Harbor IM 采用独立的接入网关、业务服务与异步 Worker。MySQL 事务保证消息、会话序号及事件的一致性，Kafka 驱动跨网关事件通知，客户端通过持久化事件流恢复断线期间的状态。项目内置 Web 聊天界面，提供 HTTP API 和 WebSocket 协议，并支持可选的 AI 回复与润色服务。

## 核心特性

| 模块 | 功能 |
| --- | --- |
| 即时通信 | 单聊、群聊、文本、图片、文件、录音文件、引用、撤回、@ 提及、消息搜索 |
| 会话与群组 | 会话分页、置顶、免打扰、未读数、群公告、邀请审批、角色与禁言管理 |
| 多设备同步 | 会话序号、用户事件游标、断线补拉、过期游标快照恢复、送达与已读回执 |
| 可靠消息 | 客户端消息 ID 幂等、事务 Outbox、异步通知、租约重试与有界任务队列 |
| 用户与权限 | 注册登录、令牌轮换与撤销、设备管理、好友关系、黑名单、资源访问控制 |
| 连接与安全 | WebSocket 心跳与背压、Redis 限流、gRPC TLS 1.3 双向认证、S3 私有附件 |
| 可观测性 | Prometheus 指标、结构化日志、请求 ID、就绪检查、敏感操作审计 |
| AI 助手 | 参考会话生成回复、润色草稿、三个候选方案，支持 OpenAI 兼容模型接口 |

## 快速开始

### 环境要求

- Docker Engine 与 Docker Compose
- Git、OpenSSL
- Linux 环境需要 `acl`（提供 `setfacl`）
- 本地开发和 CLI 示例需要 Go 1.27

### 启动服务

```bash
git clone https://github.com/lazymememe/harbor-im.git
cd harbor-im

./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d --build
```

初始化脚本会生成本地凭据和 gRPC 开发证书。首次构建需要下载 Go 依赖以及固定版本的 MinIO 源码。

启动完成后，访问 **[Web 聊天](http://127.0.0.1:18080/chat)** 注册账号并开始使用。

```bash
# 检查网关就绪状态
curl --fail http://127.0.0.1:18080/readyz
curl --fail http://127.0.0.1:18081/readyz

# 查看运行状态
docker compose ps

# 运行 CLI 端到端演示
go run ./cmd/demo
```

| 服务 | 本地地址 |
| --- | --- |
| Web 聊天 / HTTP API | `http://127.0.0.1:18080`、`http://127.0.0.1:18081` |
| OpenAPI | [API 规范](api/openapi.json) · `/openapi.json` |
| WebSocket | `/v1/ws`，连接后第一帧认证 |
| gRPC 业务服务 | `127.0.0.1:18090` |
| Business / Worker 运维接口 | `127.0.0.1:19091` / `127.0.0.1:19090` |
| MySQL / Redis / Kafka | `13316` / `16389` / `19092` |
| MinIO API / Console | `19010` / `19011` |

可在 `.env` 中配置允许访问的站点、事件保留周期及 Worker 并发数。配置项、TLS、数据备份和故障排查见[部署文档](docs/deployment.md)。停止服务使用 `docker compose down`，数据卷默认保留。

如果已经构建镜像，可以使用 `docker compose up -d --no-build`。主机编译、容器打包和原生 Go 调试流程见[部署文档](docs/deployment.md)与 [Kafka/gRPC 配置](docs/kafka-grpc.md)。

### 启用 AI 助手（可选）

在 `.env` 中设置 `LLM_BASE_URL`、`LLM_API_KEY` 和 `LLM_MODEL`，然后启动助手服务：

```bash
docker compose --profile assistant up -d --build
```

在聊天输入框中使用回复或润色功能，选择候选后可继续编辑并发送。支持的模型接口、响应格式与配置说明见 [AI 助手文档](docs/assistant.md)。

## 系统架构

```mermaid
flowchart LR
    Client[Web / CLI / API Client] -->|HTTP / WebSocket| Gateway[Gateway A / B]
    Gateway -->|gRPC mTLS| Business[Business Service]
    Gateway --> Redis[(Redis)]
    Gateway --> S3[(S3 / MinIO)]
    Business --> Redis
    Business --> MySQL[(MySQL)]
    Business -->|Committed Outbox tasks| Worker[Worker]
    Worker -->|Lease / Retry| MySQL
    Worker -->|Event notifications| Kafka[(Kafka)]
    Kafka -->|Independent consumer groups| Gateway
    Gateway -.->|HTTP| Assistant[AI Assistant]
```

| 组件 | 职责 |
| --- | --- |
| Gateway | HTTP/WS 接入、连接管理、限流、附件代理、Kafka 消费与事件分发 |
| Business | 实时鉴权、业务事务、消息序号分配、历史查询、用户事件同步 |
| Worker | Outbox 发布、通知任务、失败重试与定期清理 |
| MySQL | 消息、会话、成员、设备、用户事件及 Outbox 的持久化存储 |
| Kafka | 按用户键发布事件提示，各网关通过独立消费组接收 |
| Redis | 分布式限流与在线状态 |
| S3 / MinIO | 私有附件对象存储 |
| Assistant | Python/FastAPI 服务，通过兼容的模型接口生成回复与润色候选 |

### 消息链路

1. Gateway 接收消息命令，通过 gRPC 调用 Business。
2. Business 在 MySQL 事务内校验权限、处理幂等键、分配消息序号，并写入消息、用户事件和 Outbox。
3. 事务提交成功后，客户端收到 `server_received` ACK。
4. Worker 发布 Kafka 事件提示，各网关唤醒关联连接。
5. Gateway 按用户事件游标读取持久化事件并通过 WebSocket 分发。客户端重连后从已确认的游标续传。

消息持久化 ACK、设备送达与用户已读分别具有独立语义。详细设计见[系统架构](docs/architecture.md)、[消息与同步语义](docs/semantics.md)和 [Kafka/gRPC 链路](docs/kafka-grpc.md)。

## 性能测试

以下数据来自仓库中的历史实测报告，包含测试资源、负载模型及复现方法。

### 跨网关私聊端到端延迟

5,000 个在线 WebSocket 连接，2,500 组跨网关私聊，每秒 200 条消息，持续 60 秒。收件人接收事件后通过 HTTP 获取并验证消息正文，共 12,000 条消息。

| 指标 | P95 | P99 |
| --- | ---: | ---: |
| 持久化 ACK | 26.18 ms | 32.09 ms |
| 收件人收到事件 | 33.60 ms | 41.50 ms |
| 收件人取得正文 | 37.32 ms | 46.29 ms |

[完整实测报告](docs/evidence-p99-50ms-20261128/RESULTS.md) · [压测脚本](scripts/test-outbox-5000.sh)

### 500 人群消息批量持久化

单个 500 人群，200 条文本消息，8 条并发突发，MySQL 实例限制为 1 CPU、512 MiB 内存。以下为预热后 3 轮中位数，测试范围为业务服务与 MySQL 持久化链路。

| 指标 | 单条事务 | 批量事务 |
| --- | ---: | ---: |
| 持久化吞吐 | 37.71 msg/s | 73.18 msg/s |
| ACK P95 | 222.65 ms | 151.61 ms |
| 事务数 | 200 | 25 |

[批量发送实测报告](docs/evidence-send-batching-20261218/RESULTS.md)

## 开发与测试

```bash
make build          # 编译服务
make test           # Go 单元测试与竞态检查
make vet            # Go 静态检查
make integration    # MySQL、Redis、MinIO 等真实依赖集成测试
make distributed    # Kafka / gRPC 与双网关测试
make assistant-test # AI 助手测试
make load           # HTTP 负载测试
```

集成测试使用专用测试数据库。代码风格、工具安装、协议生成及数据恢复测试见 [CONTRIBUTING.md](CONTRIBUTING.md)。

```text
harbor-im/
├── api/              # OpenAPI、protobuf、Web 聊天界面
├── assistant/        # Python/FastAPI AI 助手
├── cmd/              # 服务入口、CLI 示例、压测工具
├── internal/
│   ├── client/       # HTTP / WebSocket 客户端
│   ├── im/           # 网关、业务服务、消息与异步任务
│   └── protocol/     # 消息协议
├── migrations/       # MySQL 迁移及校验和
├── pkg/rpcsecurity/  # gRPC 双向 TLS 配置
├── scripts/          # 初始化、测试与构建脚本
├── deploy/           # 容器构建与反向代理配置
└── docs/             # 设计文档与性能测试报告
```

## 项目文档

| 文档 | 内容 |
| --- | --- |
| [快速学习指南](docs/quickstart-learning.md) | 从启动到源码阅读 |
| [系统架构](docs/architecture.md) | 服务职责、事务、消息顺序及 Worker 设计 |
| [消息与同步语义](docs/semantics.md) | 会话、权限、回执及断线恢复规则 |
| [WebSocket 协议](docs/websocket.md) | 连接、认证、事件、心跳及重连 |
| [Kafka 与 gRPC](docs/kafka-grpc.md) | RPC、事件通知、mTLS 与故障恢复 |
| [部署与运维](docs/deployment.md) | 环境配置、TLS、监控、备份与排障 |
| [AI 助手](docs/assistant.md) | 模型服务配置及接口 |
| [贡献指南](CONTRIBUTING.md) | 开发规范与测试流程 |
| [数据库版本兼容](docs/project-versions.md) | MySQL 版本与历史数据迁移 |

历史测试报告位于 `docs/evidence-*`，记录当时源码版本的实验结果。完整原始运行日志和临时快照由测试脚本在本地生成。

## 许可证

Harbor IM 采用 [MIT + NO CLAUDE License（MITNC-1.0）](LICENSE)，SPDX 标识为 `LicenseRef-MITNC-1.0`。许可证允许符合条款的独立第三方使用、修改、分发和商业利用本项目，并明确排除 Anthropic 及许可证所定义的关联方、系统和用途，包括模型训练、评估及其他使用。具体授权与限制以完整许可证为准。

第三方组件遵循各自的许可证。
