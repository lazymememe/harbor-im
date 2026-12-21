# Harbor IM：快速学习指南

Harbor IM 是基于 Go 的即时通信系统，包含 Web 聊天界面、HTTP/WebSocket 接入、gRPC 业务服务及 Kafka 异步事件通知。可以通过浏览器、CLI、HTTP 和数据库查询观察消息生命周期。

**建议先花 10 分钟跑通，再用 30–60 分钟读一条消息的完整路径。不要一开始从数据库工具函数逐行往下读。**

接口规范见 [OpenAPI](../api/openapi.json)，业务规则见[消息与同步语义](semantics.md)。

## 1. 先跑起来：只需要这几步

在克隆后的项目根目录执行：

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d --build

# 检查依赖是否就绪：
curl --fail http://127.0.0.1:18080/readyz

# CLI 端到端演示：
go run ./cmd/demo
```

演示会自动创建两个账号，完成好友、私聊、两个实例的 WebSocket、送达/已读、第二设备同步、断线补拉、撤回、群聊。输出最后有单聊和群的 ID，后面可以用这些 ID 查数据库。

Web 聊天入口为 [http://127.0.0.1:18080/chat](http://127.0.0.1:18080/chat)。首次构建需要下载 MinIO 固定源码及依赖，已有镜像时可使用 `docker compose up -d --no-build`。旧版数据迁移见[升级说明](upgrade-1.1.md)。

| 想做什么 | 命令/入口 |
|---|---|
| 看哪些容器在运行 | `docker compose ps` |
| 看 API/Worker 日志 | `docker compose logs --tail=50 api worker` |
| 查看接口说明 JSON | `http://127.0.0.1:18080/openapi.json` |
| 运行单元测试 | `go test ./...` |
| 真实依赖 + race 回归 | `./scripts/test-integration.sh` |
| 查看压力测试结果 | `go run ./cmd/load -n 300 -c 8` |
| 停止，不删数据 | `docker compose down` |

集成测试会清空**专用 harbor_test 数据库**，不清空开发库 harbor。不要把测试 DSN 指向真实业务库。

当前 Compose 已加入独立 gRPC 业务服务与 Kafka；完整接入说明见 [Kafka/gRPC](kafka-grpc.md)，`make distributed` 验证新增链路。

## 2. 用一张图理解组件分工

```mermaid
flowchart LR
    Client[Web / CLI / API 客户端] --> API[Go API：HTTP 与 WebSocket]
    API -->|gRPC| Business[业务服务]
    Business --> DB[(MySQL：权威数据)]
    API --> Redis[(Redis：限流、在线状态)]
    API --> S3[(MinIO/S3：文件内容)]
    Worker[独立 Worker] --> DB
    Worker --> Kafka[(Kafka：持久化事件提示)]
    Kafka --> API
    Worker --> Push[本地通知提供方 / 未来的手机推送]
```

- **Go API**：接请求、限流、管理 WebSocket，通过 gRPC 调用业务服务验证身份和执行业务。
- **业务服务**：执行认证、权限和事务；命令与结果通过 protobuf 信封内的 JSON 传输。
- **Kafka**：将已提交 Outbox 的提示广播到各网关，按用户键分区，每个节点独立消费组。
- **MySQL**：用户、好友、群成员、消息、已读位置、同步事件和后台任务。消息是否存在，以这里为准。
- **Redis**：处理限流和临时在线状态；不保存权威聊天记录。事件通知统一由 Kafka 承载。
- **MinIO**：保存头像、图片、文件、录音的实际字节。MySQL 只记录文件 ID、归属、大小和类型。
- **Worker**：处理实时发布、离线通知和清理，和 API 是两个独立进程，但使用同一份业务代码。

两个 API 实例的意义是验证：A 用户连实例 1，B 用户连实例 2，也能收到消息。客户端重连时可以连接任一实例。

## 3. 先分清四种 ID

这是理解本项目最重要的一张表。

| 名称 | 谁生成 | 作用 | 示例 |
|---|---|---|---|
| `request_id` | 客户端（WS）/服务端（HTTP 日志） | 对应一次请求或排查日志 | `send-42` |
| `client_msg_id` | 客户端 | 同一逻辑消息重试时去重 | `phone-a-1001` |
| 消息 `seq` | 服务端，在会话内分配 | 排聊天顺序、历史分页、已读游标 | 会话 7 的第 19 条 |
| `event_id` / 同步 cursor | 服务端，按用户分配 | 断线后补齐这个用户的全部状态变化 | 用户 12 的第 124 次变化 |

还有 `message_id`：它是消息表的全局主键。它可以标识记录，但**聊天顺序用会话 seq**，不靠客户端时间，也不靠这个全局主键。

例子：同一条群消息在群中 `seq=19`，对 Alice 可能产生 `event_id=124`，对 Bob 则是 `event_id=68`。它们不需要相同。

## 4. 跟踪“发送一条消息”的完整路径

先打开这些文件：

```text
internal/im/http_routes.go    HTTP 地址直接绑定具名 Handler
internal/im/http_messages.go  发消息的请求类型、参数解析和业务调用
internal/im/http_requests.go  JSON、路径和查询参数解析工具
internal/im/http_middleware.go 认证、限流、超时和统一响应
internal/im/routes.go         OpenAPI 与 WebSocket 操作注册表
internal/im/http.go           HTTP 服务装配、文件传输与通用响应
internal/im/websocket.go      WebSocket 解析和响应
internal/im/account.go        Register/Login 等具名业务方法
internal/im/messages.go       SendMessage/ListMessages 等具名业务方法
internal/im/commands_*.go     每个业务操作自己的命令类型
internal/im/operation_transport.go 仅在 RPC/WS 边界把 op 解码为具体命令
internal/im/models.go         身份之外的业务命令、会话、成员、ACK 类型
internal/im/send_message.go   发送消息的核心逻辑
internal/im/core.go           事务、事件写入、基础 SQL 辅助
```

HTTP 通过独立 Handler 解析请求，构造操作专属命令并调用具名方法，例如 Gateway.SendMessage → RPC → Service.SendMessage。RPC 和 WebSocket 仅在网络入口根据 op 解码具体命令；业务层不再存在万能 Input 或按 op 分发的 Execute。各接口拒绝文档之外的 JSON 字段和查询参数；已认证接口先认证、限流，再解析业务参数。

HTTP 示例：

```http
POST /v1/conversations/7/messages
Authorization: Bearer <access_token>
Content-Type: application/json

{
  "client_msg_id": "phone-a-1001",
  "kind": "text",
  "text": "你好"
}
```

WebSocket 表达同一操作：

```json
{
  "v": 1,
  "op": "message.send",
  "request_id": "send-42",
  "data": {
    "conversation_id": 7,
    "client_msg_id": "phone-a-1001",
    "kind": "text",
    "text": "你好"
  }
}
```

两种入口均经 gRPC 调用业务服务的 `Service.SendMessage`，复用同一套发送权限和事务逻辑。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as API网关/gRPC业务服务
    participant D as MySQL
    participant W as Outbox Worker
    participant R as Kafka/API节点
    C->>A: 发送消息（client_msg_id）
    A->>D: 开启事务，验证 session
    A->>D: 锁会话，检查成员/禁言/好友
    A->>D: 检查重复 ID 和内容指纹
    A->>D: 分配 seq，写消息、events、outbox、通知任务
    A->>D: COMMIT
    A-->>C: server_received ACK
    W->>D: 短事务领取 Outbox 租约并提交
    W->>R: 发布用户事件提示
    R->>D: 拉取该用户持久化事件
    R-->>C: message.created 事件
```

在 `send_message.go` 阅读时，只抓住以下顺序：

1. **校验内容**：类型、长度、附件、引用、@成员。
2. **幂等检查**：相同 client_msg_id、相同内容，返回原消息；不同内容，返回 409。
3. **权限检查**：好友/黑名单、活跃成员、角色和禁言。
4. **分配 seq**：会话行锁保护 `seq+1`，两个并发请求不能拿到同一序号。
5. **一起写库**：消息、同步事件、Outbox、通知任务在同一事务里。
6. **提交后响应**：不是 SQL 执行完某一条就先给客户端成功。

`SendMessageCommand` 不包含 sender_id。真实发送者来自验证过的 Actor，客户端不能冒充。

## 5. “已接收、已送达、已读”是三回事

| 状态 | 意义 | 谁触发 |
|---|---|---|
| `server_received` | 服务端已经持久化消息 | 发送事务提交成功 |
| `delivered_seq` | 某设备明确确认收到至哪个会话序号 | 设备调用 delivered |
| `read_seq` | 用户确认看到了哪个会话序号 | 客户端调用 read |

服务端把数据写进 WebSocket，不代表设备已经处理；设备回复心跳，也不代表用户看过。

已读推进使用 `GREATEST(原游标, 新游标)`。例如手机报已读到 20，随后平板报 15，最终仍是 20。

群聊按成员保存读游标，再计算有多少人的游标已经越过某条消息。不为每条群消息都插入几百条回执。

## 6. 为什么既有 Outbox，又有 events？

它们解决不同的问题：

- **messages**：聊天正文是什么。
- **events**：这个用户自上次同步后发生了哪些变化。
- **outbox**：有哪些“提醒在线节点去取事件”的发布任务还没处理。

假设 MySQL 已提交，API 突然宕机，还没来得及实时通知对方。Outbox 已经和消息一起保存，Worker 能继续发布；客户端也能直接从 events 补拉。

不能只补拉新消息。否则“别人撤回了一条旧消息”“自己被踢出群”“另一个设备已读”都会丢失。events 因此包含消息、撤回、成员、会话设置、设备等变化。

事件主要携带资源 ID，不复制正文。客户端收到事件后重新请求资源，服务端再次检查当前权限。

**重复到达是正常情况。**客户端按 `(账号, event_id)` 去重，发送重试则保留原 client_msg_id。不要把它理解成端到端 exactly-once。

## 7. 断线恢复怎么读代码？

阅读 `internal/im/sync.go` 和 `websocket.go` 的 `events` 方法。

正常恢复：

```text
保存“已经处理”的 event_id
    → 重连时 auth.after=该游标
    → 按顺序收到缺失事件
    → 应用到本地后再推进游标
```

事件默认保留 24 小时。过期返回 410 `cursor_expired`：

```text
获取 sync.snapshot
    → 替换本地元数据
    → 丢弃旧历史缓存，重新加载有权访问的历史/成员
    → 从快照 cursor 继续补增量
```

当前每连接每秒还有一次数据库补查，保证 Kafka 提示丢失后能恢复。它比较容易理解，但连接规模变大后有查询成本；按用户合并轮询尚未在这轮实现。

## 8. 读操作为什么不再和发消息争同一把锁？

看 `models.go` 的 `isReadOperation` 与 `conversation`，再看 `auth.go` 的 `Execute`。

- **写操作**：READ COMMITTED，锁定会话，保护序号和权限变更之间的顺序。
- **只读操作**：只读 REPEATABLE READ，从同一个一致快照读取身份、成员和消息，不对会话加 `FOR UPDATE`。

这样查一页历史不会因为另一个发送事务持有会话写锁而等待。

权限边界也要理解：一个读请求已经建立合法快照后，可以完成这次读取；移除成员/撤销会话提交后的**新请求**会被拒绝。我们没有用缓存角色绕过数据库授权。

对应测试：`ReadSnapshotDoesNotBlockWriterAndRevocationApplies`。它在一个事务里持有会话写锁并准备移除成员，另一个请求仍能读取之前合法的快照；提交移除后，新请求马上失败。

## 9. Worker 的租约是什么？

先读 `queue.go`，再读 `worker.go`。

```mermaid
stateDiagram-v2
    pending --> processing: 短事务领取，生成租约 token
    processing --> done: 调用成功，token 匹配
    processing --> pending: 暂时失败，延迟重试
    processing --> failed: 尝试次数耗尽
    processing --> processing: 租约过期，其他 Worker 重领
    pending --> cancelled: 关闭推送/已读/权限失效
    processing --> cancelled: 关闭推送，使租约失效
    processing --> invalid: 当前版本设备 token 已失效
```

租约好比“这份任务在接下来 30 秒由我处理”。领取时加数据库锁，**领取事务提交后就释放锁**，再调用 Redis 或推送平台。

完成时更新条件包含：

```sql
WHERE id = ? AND status = 'processing' AND lease_token = ?
```

如果 Worker A 卡住，租约过期被 B 重领，A 后来返回也不能覆盖 B 的状态。这叫用 token 阻止过期执行者写回。

Outbox、推送和清理各有独立循环。一个推送请求很慢，不会拖住整个实时发布循环。

设备推送还使用 `push_version`：旧 token 被平台判定失效时，如果设备已经注册新 token，旧响应不能把新 token 禁用。将 push_token 设为空会关闭推送并取消队列任务。已经进入外部平台的请求可能仍到达，这种外部副作用无法靠撤销数据库记录收回。

## 10. 学会看数据库：先记这几张表

| 表 | 快速理解 |
|---|---|
| users / sessions | 人是谁、当前是哪次设备登录 |
| friendships / blocks | 能不能发起私聊 |
| conversations / members | 聊天房间、角色、历史边界、读游标、个人设置 |
| messages | 消息正文和会话 seq |
| events | 每个用户的持久化变化序列 |
| outbox | 实时提示的后台任务 |
| push_jobs | 每个设备的离线通知任务 |
| files | 文件元数据；字节在 MinIO |
| audit_events | 谁做了群管理或设备撤销等敏感操作 |

演示后，可安全执行这个只读查询：

```bash
docker compose exec -T mysql sh -c '
MYSQL_PWD="$MYSQL_PASSWORD" mysql -u harbor harbor -e "
SELECT id,conversation_id,seq,sender_id,kind,recalled
FROM messages ORDER BY id DESC LIMIT 10;
SELECT status,COUNT(*) FROM outbox GROUP BY status;
SELECT version FROM schema_migrations ORDER BY version;
"'
```

要确认撤回，不必打印私聊正文：看 recalled 是否为 1，并检查消息仍保留原 seq。原序号不能重新分配给另一条消息。

新成员只能读 `seq > joined_seq`；清空个人历史后还要满足 `seq > clear_seq`。两者取较大值，就是 `Membership.HistoryFloor()`。

## 11. 会话列表的新接口

1.1 由后端排序：置顶优先 → 最近消息优先 → ID 用于打破同时间的平局。

```http
GET /v1/conversations?limit=20
Authorization: Bearer <access_token>
```

```json
{
  "data": {
    "items": [{"id": 7, "pinned": 1, "activity_at": "2026-11-07T00:00:00Z"}],
    "next_cursor": "<不透明字符串>",
    "has_more": true,
    "revision": 12
  }
}
```

上面省略了会话的其他返回字段。继续请求传 `cursor=next_cursor`；不能拿最后一条会话的 ID 当新游标。

如果分页期间有新消息或置顶变化，旧游标可能漏掉已经移到前面的会话。服务端通过 revision 检测这种变化，返回 409 `list_changed`；客户端重新从第一页加载。`conversation.get` 和其他列表接口没有跟着改变返回结构。

## 12. 推荐的阅读顺序

| 阶段 | 看什么 | 读完能回答的问题 |
|---|---|---|
| 10 分钟 | README、cmd/demo | 怎么启动，哪些功能已经能跑？ |
| 15 分钟 | routes → http/websocket → Execute | 一个请求如何进入同一个业务层？ |
| 20 分钟 | models → send_message → emit/runTx | 为什么不会重复存消息？为什么 ACK 可信？ |
| 15 分钟 | sync → queue → worker | 宕机、断线、重试时靠什么恢复？ |
| 15 分钟 | groups → files → migrations | 权限、文件和数据库升级如何保护数据？ |
| 后续 | integration_test、improvements_test | 怎样用测试证明并发和异常行为？ |

Go 阅读提示：

- `context.Context` 传递取消和超时，不用来存未经验证的身份。
- `defer` 用于归还连接、回滚未提交事务、关闭文件/计时器。
- `sync.WaitGroup` 等待 Worker 的三个循环结束。
- `chan` 是进程内协作工具；跨实例不会通过 Go channel 通信，而是 Redis 提示 + MySQL 事件。
- `PushProvider` 是替换推送服务的接口；当前 LocalProvider 真的写数据库，但不发送到手机。
- 旧 SQL 辅助仍通过私有 dbAbort/Fault 中止事务，由 runTx 回滚并转换为错误；这是一处待继续重构的内部设计，不是建议在所有 Go 业务中用 panic 代替 error。事务之外的新队列接口使用显式 error。

## 13. 三个适合练手的小实验

**实验 A：消息重试。**运行并阅读 `ConcurrentIdempotencySequenceAndUnread`：同一个 client_msg_id 发 20 次，数据库为什么只增加一条？把正文改掉，为什么应返回冲突？

**实验 B：慢推送。**运行 `SlowPushDoesNotStallOutbox`：推送提供方阻塞时，Outbox 是否继续清空？关注短事务边界，而不是只看 goroutine 数量。

**实验 C：排序变化。**运行 `SortedConversationCursorAndConcurrentChange`：先取第一页，再给另一个会话发消息，继续旧分页为什么得到 list_changed？

只跑1.1 版本的专项测试：

```bash
./scripts/test-integration.sh -run 'TestIntegration/V2Improvements'
```

不要一开始修改幂等唯一键、去掉会话写锁或删除 Outbox。可以先改展示字段，再自己写一个“旧行为失败、新行为通过”的小测试，逐步学习。

## 14. 哪些地方还不是最终形态？

本轮完成读写锁分离、Worker 租约/独立调度、推送关闭与 token 版本保护、服务端会话排序、关键业务类型、多版本迁移和脱敏诊断。

尚未完成的优化包括：按用户合并 WebSocket 轮询、未读计数增量维护、索引搜索替代子串扫描、全量快照分批恢复，以及把剩余查询 map 和事务中止助手改成强类型返回值及显式错误。APNs/FCM、公网 TLS 证书和生产灾备仍需要外部配置与验证。

学习时先理解当前实现的边界，再考虑这些扩展；不需要为了学习而先引入微服务或更多中间件。
