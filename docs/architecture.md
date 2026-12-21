# 架构与关键决策

```mermaid
flowchart LR
    C[客户端] -->|HTTP / WebSocket| A[API 网关 A / B]
    A -->|gRPC + 服务凭据| S[独立业务服务]
    S --> DB[(MySQL: messages / events / outbox)]
    A --> O[(S3 / MinIO 附件字节)]
    W[独立 Worker] --> DB
    W -->|同步 ACK 后完成 Outbox| K[(Kafka)]
    K -->|每节点独立消费组| A
    A -->|持久化补拉经 gRPC| S
    A --> R[(Redis: 限流 / 在线)]
    S --> R
    W --> P[通知提供方]
```

## 网关与业务服务

关键会话、成员权限、消息发送命令、消息 ACK、队列租约已有显式 Go 类型；每个操作使用专属 Command，部分查询结果仍使用 map。认证、关系、会话、群组、消息、同步、附件、通知分别组织在 `internal/im` 的业务文件。Gateway 负责 HTTP/WebSocket 解析、限流、连接和附件字节代理；Gateway 类型没有 SQL 连接，不接收数据库凭据。所有会话鉴权、资源权限和状态修改都由 Service 经 gRPC 执行。资源授权在业务事务中执行，不接受客户端身份/角色作为权限依据。文件流走独立 Upload/Download 服务方法，状态检查仍复用同一服务。

业务服务内部保持模块化组织，发送→权限→消息→事件→通知仍是一个 MySQL 事务。网关使用专用 protobuf SendMessage、SyncEvents RPC 处理高频链路；其他管理/查询暂用 Execute JSON 信封，保留 int64 精度。附件上传失败后的状态恢复由业务服务执行，网关转发授权结果并代理对象字节。

运行拓扑只有一套：Gateway → gRPC → Service，Worker → Kafka → Gateway。Service 使用 SendMessage、CreateGroup 等具名方法处理业务事务；OpenGateway 只创建RPC/Redis/S3/Kafka客户端，不会打开SQL连接。缺失 GRPC_BACKEND 或 KAFKA_BROKERS 明确拒绝启动，已删除本地业务执行和 Redis 事件发布兼容路径。Redis 继续承载限流和在线状态。

迁移、对象存储初始化和 Kafka 初始化各自只连接目标依赖。业务进程持有 MySQL、Redis 和可选的 Outbox 直投客户端。Worker 持有 MySQL、Redis、对象存储及 Kafka 发布客户端。网关和 Worker 运行各自的就绪检查，业务进程检查数据库迁移版本和 Redis。

## 顺序与提交

可选的回复/润色助手通过独立 HTTP 路径接入：网关完成用户鉴权、限流和会话访问检查，再调用 Python 服务；Python 使用同一用户令牌从原有网关读取授权历史，模型生成后再次校验历史和权限。模型调用不进入消息业务事务，不写消息、事件或回执；用户选择并确认发送时才走原有发送事务。部署与协议见 [智能回复与润色](assistant.md)。

下述步骤针对写请求；查询历史/成员/搜索等读请求使用只读 REPEATABLE READ 一致快照，不获取会话排他锁。

1. 写请求的身份会话加共享锁，防止正在执行的写事务被中途撤销。
2. 会话加排他行锁，检查成员/禁言、消息指纹和引用权限。
3. 增加会话 seq，写消息；对接收用户按 ID 顺序增加 event_seq、写 events 和 outbox；创建通知任务。
4. Commit 成功后才返回 server_received ACK。

每用户 event_seq 分配更新锁一直持有到提交，不能用 AUTO_INCREMENT 全局事件 ID 当作已提交游标，否则并发事务可能以错误顺序提交，导致客户端跳过较小但晚提交的 ID。会话 seq 同理以会话行事务锁保护。消息表实际主键虽是自增 ID，但客户端历史顺序使用会话 seq。

消息发送默认按会话聚合。每批最多 8 个请求，聚合等待最长 2ms，单条请求仍使用原发送事务。一个批次先锁定会话，逐条校验权限与幂等键，再为通过检查的新消息分配连续 seq，批量写入消息、事件、Outbox 和推送任务。每个接收用户的 event_seq 一次推进新消息数，所有新增事件按对应消息顺序排列。普通业务校验错误只影响对应请求；SQL 错误导致整批回滚，所有成功 ACK 都在提交后返回。队列按进程全局 1024 条、每会话 256 条限制，满时返回 503 供客户端幂等重试。多业务进程仍依靠 MySQL 会话行锁确定跨批次顺序。设置 `SEND_MESSAGE_BATCHING=false` 可切换到单条发送事务。

跨多个资源可能形成锁顺序反转；MySQL 死锁或锁超时会整体回滚并重试最多 5 次。业务事务内不做不可逆外部副作用。内部 Tx 助手用私有 dbAbort 哨兵中止工作单元，runTx 统一 rollback；其他程序错误不被伪装成正常结果。集成测试通过人为制造事件计数溢出确认消息和序号同时回滚。

## 投递与恢复

MySQL events 是可靠数据；Outbox 是可重试的发布意图。Worker 将提示按用户键发布到 Kafka，等待 broker ACK 后才标记完成。每个 API 节点使用不同消费组接收全部提示，派发本地唤醒后提交 offset。网关按用户索引本机连接，收到提示时只唤醒该用户。每个活跃 socket 每秒通过业务服务按自身游标检查数据库，即使 Kafka 提示丢失、消费者或节点失效，持久化状态仍可恢复；业务服务故障时 RPC 返回不可用，不绕过服务直接执行。事件不携带正文，所以权限变化之后的旧事件不会绕过最新的消息访问检查。

代价是活跃连接带来周期性数据库查询，群发事件随群成员数量增长。此版本明确限制群规模为 500，不宣称支持十万连接。扩展时可以合并同用户各连接的轮询、批量 Outbox、持久化广播分层；目前首先保证可解释、可测试的可靠性。

WS 每连接一个写协程，有限缓冲队列，单条入站消息 64 KiB。入站处理串行提供自然背压，输出队列满或写入超过 5 秒时关闭连接；客户端再用持久化游标恢复。连接关闭不会修改消息“已读”，也不会把发送到 TCP 缓冲区当作设备已收到。

## 存储边界

MySQL 保存所有权威状态，Redis 保存限流和具有过期机制的近似在线状态。默认部署和本地脚本的 UTF-8 MySQL 连接启用 `interpolateParams=true`，由驱动转义和绑定参数，避免每次查询临时 prepare/execute/close 的额外往返；业务 SQL 仍使用占位符。不同部署/测试必须使用不同 REDIS_NAMESPACE；Kafka 提示包含同一命名空间，消费组也按命名空间隔离。S3 中对象以随机内部 ID 寻址，不允许任意客户端 URL 或路径。

文件状态转换与外部 I/O 分离；上传后提交 ready，挂起状态可以被垃圾回收。文件被引用/头像设置时锁定文件行，清理也先锁文件；清理不能先检查未引用再直接删除而放开竞态窗口。

## 本次技术选择

- 使用 MySQL 8.4 而非 PostgreSQL，符合最终技术栈；搜索和真实集成测试都使用 MySQL。
- 不透明数据库会话令牌方便立即撤销，避免 JWT 黑名单和双重缓存一致性。
- 用户级持久化事件流包含元数据变化，避免只补拉新消息造成撤回/踢人状态丢失。
- 群读回执用成员游标；不建立每条消息×每个群成员的记录。
- S3 访问走受控代理，牺牲一定吞吐以得到明确的大小、类型和访问控制边界。
- 本地通知提供方可观察、可故障注入，真实手机推送作为明确的外部集成边界。

参考：[MySQL 锁定读取与 SKIP LOCKED](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)、[Redis Pub/Sub 至多一次语义](https://redis.io/docs/latest/develop/pubsub/)、[MinIO 官方源码分发说明](https://github.com/minio/minio)。

## Worker 租约与取消

claimTask 在短事务中领取并写入 processing/lease_token/lease_until，随后提交。网络发布或推送在事务外执行；finishTask 的条件更新必须匹配 ID、processing 和 token。旧 Worker 超时后完成，不能覆盖新 Worker 的租约。三条独立循环分别处理 Outbox、推送和清理，退出时取消 context 并等待全部循环结束。

设备 token 每次修改推进 push_version。旧 token 的 InvalidDevice 响应不会禁用新 token；关闭推送会使已有租约失效。外部平台已经开始发送的请求仍可能到达设备，这不是数据库事务能撤回的。

清理每轮最多运行 30 秒。它优先处理首条保留事件最早过期的用户，每位用户在一个短事务内删除最多 500 条连续过期事件并同步推进 `event_floor`。遇到仍在保留期的事件时停止推进，确保补拉游标不会跳过它。已完成的 Outbox、旧通知和审计记录分批删除，每次最多 500 条，下一轮继续处理积压。

## Worker 受控并发

Outbox 默认使用 4 个消费者；通知默认允许 8 条并发处理，通过 OUTBOX_CONCURRENCY/PUSH_CONCURRENCY 配置（1–64）。通知调度器按空闲槽位每次最多领取 8 条，立即并发执行；已完成的任务按结果合并回写，每条记录同时匹配 id 与 lease_token。慢推送只占用自己的槽位，其余槽位持续领取任务，不等待整批完成。无效设备仍逐条在事务中校验 token 版本。超出处理能力的任务留在 MySQL，不预领到内存等待。每次领取、处理和回写各有最长 10 秒的 context，空队列或领取失败后等待 100ms；停止时取消 context 并等待所有发送退出。通知和 Outbox 独立运行，清理仍独立调度。

重试完全由数据库 attempts/available_at/lease_token 控制，网络调用不占数据库事务。WebSocket 连接读写和事件循环保持专用协程。增加消费并发也增加空闲查询和连接占用，需要结合数据库预算配置。

批量积压测试中，固定 worker 比同并发 agilePool 快约 5%–19%；双突发测试中表现接近，agilePool 未展现明确资源优势，因此最终采用原生 worker，并移除 agilePool 依赖。历史结果见 [Worker 并发验证](worker-performance.md) 与 [波动负载补测](worker-burst-performance.md)。
