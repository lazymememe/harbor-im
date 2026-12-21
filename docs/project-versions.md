# MySQL 版本与历史数据兼容

本仓库维护使用 MySQL 和 Kafka 的 Harbor IM 版本，包含账号、好友、群组、文件、消息、回执、AI 助手、gRPC 网关及 Worker。

消息、会话序号、用户事件、Outbox 和推送任务在 MySQL 事务中提交；消息 ACK 等待 SQL 事务完成。Worker 发布 Outbox 到 Kafka，网关消费提示并从 SQL 事件流补拉。原项目不再提供 Raft 模式、管理命令、节点通信端口或 etcd Raft 依赖。

## 历史 Raft 实验

早期开发曾探索基于 Raft 的消息日志和日志复制，独立实验模块保存在维护者的本地归档中。公开仓库采用 MySQL 事务、持久化事件流和 Kafka 通知的架构。

## 数据库兼容

`003_message_log.sql` 的内容及顺序保持不变，仅用于兼容已经应用该迁移的 MySQL 数据库，防止迁移版本回退或校验和不匹配。MySQL 业务代码不再读写 `message_log_control`。该历史迁移用于保持已有数据库版本兼容。

如果要使用曾经真正启用 Raft 的数据库，先在原 Raft 部署中按对应版本文档完成有序 rollback，确认已提交消息全部归档、数据库 mode 回到 mysql 后才能用于本项目；不能把纯 MySQL 版本直接接到仍在写入的 Raft 数据库。

## 历史验证

- 两个模块的 `cmd/harbor` 均可独立构建。
- MySQL 模块 `go vet ./...` 通过，依赖列表不含 etcd Raft 或本项目的 messagelog 包。
- `HARBOR_INTEGRATION=0 go test -race ./... -skip '^TestAssistant(Forwarding|Failures|DeadlineAndNoRedirect)$'` 通过；当前环境禁止监听端口，三个助手 HTTP 测试跳过，真实数据库/Redis/Kafka/S3 集成测试未启用。
- Raft 副本的 `go test -race ./internal/messagelog ./internal/im -run 'Raft|Snapshot|Checkpoint|Node' -count=1` 通过；真实三节点依赖集成测试未启用。
- 历史 SQL 迁移文件与分离前副本逐字节相同。
