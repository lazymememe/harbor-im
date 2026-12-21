# 热点群消息批量发送验收

日期：2026-12-18。使用独立 MySQL 8.4.10 测试容器对比同一源码中的单条发送事务和批量发送事务，未使用开发数据。

## 实现

- 每个活跃会话维护 FIFO 等待队列，每批最多 8 条，聚合等待最多 2ms。每会话等待队列容量 256，进程全局未完成请求上限 1024。队列满返回 503，客户端可用原 `client_msg_id` 重试。
- 同批请求在同一事务内进行会话锁定、权限与指纹检查，按入队顺序为新消息分配连续 seq。已有消息和批内重复均返回原消息的 ID/seq，指纹冲突仅拒绝当前请求。
- 一次更新会话序号、批量插入消息、一次增加每位接收用户的事件计数，再批量插入逐条事件、Outbox 和设备通知任务。提交后才返回 ACK。跨业务实例依靠 MySQL 行锁保持顺序。
- 单条请求继续调用原发送事务。默认启用 `SEND_MESSAGE_BATCHING=true`，可通过设为 false 切换到单条发送。无需数据库迁移。

## 压测方法

- MySQL 8.4 容器限制为 1 CPU、512 MiB 内存，InnoDB buffer pool 64 MiB，最大连接 40。业务测试 SQL 连接池最大连接 16。
- Go 1.27.0，`GOMAXPROCS=2`、`GOMEMLIMIT=192MiB`、`GOGC=50`。
- 同一个 500 人群，200 条唯一短文本消息，每次同时发出 8 条，等待该批 ACK 后发下一批。所有设备无推送 token。
- 直接调用业务服务真实 `SendMessage` 入口，执行完整 MySQL 消息、同步事件、Outbox 及推送任务事务。Outbox 使用直投租约模式；每轮保留持久化 Outbox 行，只清空内存交接队列。没有启动 Kafka、网关、WebSocket 或实际推送 Worker，故数据反映持久化 ACK 及数据库压力。
- 两个模式交替执行各 4 轮，第 0 轮作为预热，统计后 3 轮的中位数。每轮重置独立数据库并重新创建相同的群成员、会话和设备会话。
- 两组每轮均验证 200 条消息、100,000 条用户事件及 100,000 条 Outbox 行、会话序号连续、每用户事件序号及会话列表修订号正确、事件正文中的 seq 顺序正确、Outbox 与事件一一对应。SQL 次数由实际 MySQL 驱动包装器记录；行锁等待为独立 MySQL 实例 `Innodb_row_lock_time` 增量。

## 结果

| 指标 | 单条事务 | 批量事务 | 变化 |
|---|---:|---:|---:|
| 持久化吞吐（条/秒） | 37.705 | 73.184 | +94.09% |
| ACK P50（ms） | 117.253 | 103.410 | -11.81% |
| ACK P95（ms） | 222.646 | 151.611 | -31.90% |
| ACK P99（ms） | 259.402 | 221.247 | -14.71% |
| 200 条请求耗时（s） | 5.304 | 2.733 | -48.48% |
| 事务数 | 200 | 25 | -87.50% |
| SQL 查询次数 | 1200 | 700 | -41.67% |
| SQL 执行次数 | 1200 | 150 | -87.50% |
| MySQL 累计行锁等待（ms） | 18,356 | 0 | -100% |

| 轮次 | 单条吞吐（条/秒） | 批量吞吐（条/秒） | 单条 ACK P99（ms） | 批量 ACK P99（ms） | 单条锁等待（ms） | 批量锁等待（ms） |
|---|---:|---:|---:|---:|---:|---:|
| 0（预热） | 35.288 | 78.301 | 316.566 | 202.032 | 19,367 | 0 |
| 1 | 37.705 | 77.063 | 261.442 | 205.251 | 18,540 | 0 |
| 2 | 37.276 | 71.370 | 259.402 | 234.860 | 18,356 | 0 |
| 3 | 38.450 | 73.184 | 248.737 | 221.247 | 18,102 | 0 |

在该单业务实例单热点群负载下，每轮 200 个请求按 8 条并发突发发送，被合并成 25 个事务。应用层先按会话排队，数据库未观测到行锁等待。其他会话、业务实例和群管理操作仍可能产生数据库锁竞争。单条低负载消息增加最多 2ms 的聚合等待。上述增幅不代表完整 Kafka/HTTP/WebSocket 端到端链路吞吐或生产容量。

## 正确性验收

`TestSendMessageBatchIntegration` 使用真实 MySQL 并验证以下场景，普通运行和 Go `-race` 均通过。

- 批内、跨批次以及两个独立业务批处理实例并发发送，保证消息 seq 连续且唯一。
- 批内相同 ID、规范化 mentions 指纹相同，返回同一个 message_id/seq；同 ID 不同内容返回 `idempotency_conflict`。相同 ID 在不同发送者或会话中可以用于不同消息。
- 权限、无效会话、无效引用的单条业务错误独立返回，有效消息仍提交；批内引用前一条已验证的新消息得到正确处理。
- 人为设置用户事件计数接近 BIGINT 上限，制造批量消息插入后的 SQL 错误，确认整批事务回滚、无 ACK、无交接任务，恢复后使用原 ID 重试生成连续 seq。
- 每个用户按 4 条分页拉取同步事件，游标连续正确；历史消息按 seq 逆序返回。
- 验证设备通知的发送者排除、隐藏会话恢复、直投租约交接顺序、私聊附件与引用、拉黑及旧单条发送事务对批量消息的幂等兼容。

## 复现

准备可丢弃的 MySQL 数据库 `harbor_send_batch_test`。该测试会清理指定数据库的业务表，校验数据库名后才运行。

```bash
export SEND_BATCH_TEST_DSN='root:TEST_PASSWORD@tcp(127.0.0.1:13327)/harbor_send_batch_test?parseTime=true&interpolateParams=true'
HARBOR_SEND_BATCH_TEST=1 go test -count=1 -v ./internal/im -run '^TestSendMessageBatchIntegration$'
HARBOR_SEND_BATCH_TEST=1 go test -race -count=1 -v ./internal/im -run '^TestSendMessageBatchIntegration$'
GOMAXPROCS=2 GOMEMLIMIT=192MiB GOGC=50 HARBOR_SEND_BATCH_BENCH=1 go test -count=1 -v ./internal/im -run '^TestSendMessageBatchPerformance$' -timeout 180s
```

原始输出保存在本机 `output/.send-batch-bench/benchmark-final.txt`、`race.txt` 和 `all-tests.txt`。
