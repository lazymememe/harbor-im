# 项目版本分离

当前 `harbor-im` 为基于现有代码重建的 MySQL 版本。由于分离前仓库没有 Git 提交和旧源码备份，本版本不保证与加入 Raft 之前的源码逐字相同。保留现有账号、好友、群组、文件、消息、回执、Python 助手、gRPC 网关、Kafka 和 Worker 功能，以及 SQL 事件批处理等改进。

消息、会话序号、用户事件、Outbox 和推送任务在 MySQL 事务中提交；消息 ACK 等待 SQL 事务完成。Worker 发布 Outbox 到 Kafka，网关消费提示并从 SQL 事件流补拉。原项目不再提供 Raft 模式、管理命令、节点通信端口或 etcd Raft 依赖。

## Raft 项目

分离前的源码保存在 `project-versions/harbor-im-raft/`，有独立 `go.mod`，可直接进入该目录开发和构建。父项目的 Go 命令不会遍历这个独立模块，Docker 构建也排除了副本。副本保留原有 Raft 代码、配置示例、迁移、设计文档和测试证据。

新的日志复制精简版位于 `project-versions/harbor-im-raft-logreplica/`，也是独立 Go 模块。它在 Raft 模式移除了 Kafka/SQL Outbox 通知链路，保留 MySQL 批量归档；其改动和性能测试脚本不会覆盖上面的原 Raft 副本或主项目。

副本没有复制私有 `.env`、编译制品和测试 WAL；需要运行时按该项目文档配置独立环境、数据库和端口。历史测试 WAL 仍保留在父目录 `.raft-test-data/`，未删除或迁移。父项目与副本使用相同 Go 模块路径，但各自在所属模块内编译，不相互导入。

## 数据库兼容

`003_message_log.sql` 的内容及顺序保持不变，仅用于兼容已经应用该迁移的 MySQL 数据库，防止迁移版本回退或校验和不匹配。MySQL 业务代码不再读写 `message_log_control`。本次分离没有连接、迁移或清空任何数据库，没有切换正在运行的实例。

如果要使用曾经真正启用 Raft 的数据库，先在 Raft 项目中按照原文档完成有序 rollback，确认已提交消息全部归档、数据库 mode 回到 mysql 后才能用于本项目；不能把纯 MySQL 版本直接接到仍在写入的 Raft 数据库。

## 本次验证

- 两个模块的 `cmd/harbor` 均可独立构建。
- MySQL 模块 `go vet ./...` 通过，依赖列表不含 etcd Raft 或本项目的 messagelog 包。
- `HARBOR_INTEGRATION=0 go test -race ./... -skip '^TestAssistant(Forwarding|Failures|DeadlineAndNoRedirect)$'` 通过；当前环境禁止监听端口，三个助手 HTTP 测试跳过，真实数据库/Redis/Kafka/S3 集成测试未启用。
- Raft 副本的 `go test -race ./internal/messagelog ./internal/im -run 'Raft|Snapshot|Checkpoint|Node' -count=1` 通过；真实三节点依赖集成测试未启用。
- 历史 SQL 迁移文件与分离前副本逐字节相同。
