# 1.1 改进与升级说明

> 本文记录历史版本的实现。当前版本已删除通用 Input 和 Service/Gateway.Execute，业务入口使用操作专属 Command 和具名方法。
本轮对应“读写锁、Worker、推送关闭、会话排序、关键类型和快速学习文档”的改进。没有重写原始数据库迁移，也没有修改电商项目。

## 行为变化

| 项目 | 1.0 | 1.1 |
|---|---|---|
| 历史/搜索/成员等只读请求 | 会话 FOR UPDATE | 只读 REPEATABLE READ，无会话排他锁 |
| Worker 调度 | Outbox/推送/清理串行 | 三条独立循环，退出时一起等待 |
| 网络调用 | 可能持有数据库事务 | 先提交领取事务，再调用网络 |
| 任务恢复 | 依靠原事务回滚 | 30 秒租约 + token 条件写回 + 过期重领 |
| 关闭推送 | 清空 token 但旧任务可能继续 | 禁用、取消 pending/processing、使旧租约失效 |
| token 轮换 | 旧失效响应可能影响新 token | push_version 校验，旧响应不能误禁用新 token |
| 会话列表 | ID 顺序、只返回 pin 标志 | 置顶/最近消息/ID 排序，修订号保护的 cursor 分页 |
| 关键业务数据 | 通用 map 和 Input | Conversation、Membership、SendMessageCommand、MessageACK、Lease、PushTarget、ConversationPage |
| 迁移 | 单个版本 | 顺序版本、校验和、语句进度、中断恢复 |
| 诊断 | 通用内部错误 | 脱敏错误类别、数据库错误码、队列死信/处理中/逾期指标 |

## 唯一需要客户端调整的接口

`GET /v1/conversations`：

- 原来的 `data: [...]` 改为 `data: {items,next_cursor,has_more,revision}`。
- 使用 `cursor` 参数，数值 `after>0` 返回 400；不静默按旧规则分页。
- 返回 409 `list_changed` 时重新从第一页开始。
- WebSocket `conversation.list` 使用相同 data 输入与输出。
- 会话详情、历史消息、好友列表和同步事件的协议保持原有形状。

API 文档版本已更新为 1.1.0。

## 升级本地环境

先保留源代码与数据库备份；下面步骤对同一个 harbor-im Compose 项目执行，不要换 project name 或删除卷。

```bash
# 在项目根目录执行
./scripts/backup-mysql.sh /tmp/harbor-before-1.1.sql

# 先构建新镜像，暂不切换流量。
./scripts/build-local-images.sh

# 停止使用旧业务代码的进程，再升级表结构。
docker compose stop api api2 worker
docker compose run --rm --no-deps migrate

# 启动新版本（这里不重复拉取或构建）。
docker compose up -d --no-build
curl --fail http://127.0.0.1:18080/readyz
curl --fail http://127.0.0.1:18081/readyz
```

新增迁移 `002_delivery_and_lists.sql`：users.conversation_revision、conversations.activity_at、sessions.push_version，以及两个队列表的 lease_token/lease_until/索引。历史会话活动时间从已有消息初始化；原账号、会话、消息与文件不删除。

MySQL DDL 不是整个文件的单事务。迁移器用逐语句记录和元数据检查恢复 v2 已提交的 ALTER；检查到无法安全解释的部分结构时停止并要求排查。不要修改已记录校验和的 SQL 文件。

任务 attempt 现在表示领取尝试数，包括进程领取后崩溃；在线设备的正常延期会归还此次额度。已进入外部平台的请求可能在关闭推送后完成，不能承诺撤回这个外部副作用；本地队列的取消状态不会被旧响应覆盖。

## 本轮范围与剩余项

本轮没有实现 APNs/FCM，也没有声称实现全部性能优化。每连接轮询、实时 COUNT 未读、LIKE 搜索、一次性全量快照、通用传输 Input 和部分 map/事务哨兵仍保留。它们的后续方向已经在快速学习指南中标明。

原始验收记录在 docs/verification.md，1.1 的新增验证在 docs/verification-1.1.md。旧压测结果不作为新版本性能提升的证据。
