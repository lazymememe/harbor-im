# 1.0 历史验收记录

本文件保留首版测量与证据；当前 1.1 的变更和验证请看 [1.1 验收记录](verification-1.1.md)。

本记录对应本目录交付的 Go/MySQL 版本。时间采用 Asia/Shanghai；原始压测 JSON 使用 UTC。所有结果来自实际执行，不是预估容量。

## 实际环境

- Linux amd64，Intel Core i7-14650HX，24 个逻辑 CPU，约 14 GiB 内存；测试时机器还有其他应用运行，并非专用压测主机。
- Go 1.27.0，Docker Engine 29.7.2，MySQL 8.4.13，Redis 7.4.12。
- MinIO 从官方 commit `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a`（RELEASE.2025-10-15T17-29-55Z）自行构建。未注入官方发行版 ldflags，所以 `--version` 显示 DEVELOPMENT.GOGET；源码 revision 已固定，不是伪造发行版本号。
- 真实 Docker 服务提供 MySQL/Redis/MinIO。集成测试启动两个 Go HTTP/WS 实例；完整 Compose 另运行两个独立 API 容器和一个 Worker。
- 原始环境信息：[environment.txt](evidence/environment.txt)。

## 格式、静态和文档检查

| 检查 | 结果 |
|---|---|
| gofmt 检查 | PASS，无未格式化 Go 文件 |
| go vet ./... | PASS |
| go test -race ./... | PASS；独立运行时集成测试明确 SKIP，需要专用依赖配置 |
| scripts/test-integration.sh | PASS，真实 MySQL/Redis/MinIO，包含 -race |
| bash -n scripts/*.sh | PASS |
| OpenAPI 各 JSON Schema 与内部引用 | PASS；OpenAPI 3.1，50 个路径、59 个操作、62 个 schema |
| 路由/OpenAPI 契约测试 | PASS，所有 Routes 方法/路径/operationId 均在文档中存在 |

原始证据：[静态检查](evidence/static-checks.txt)、[单元/race](evidence/unit-race.txt)、[完整集成/race](evidence/integration-race.txt)。源码中没有以 TODO、固定成功或空函数替代已声明的业务功能。

## 功能与测试对应

最终完整集成运行：11 个测试组通过，集成主体约 29.48 秒，race 包执行约 30.52 秒；另有 5 个核心单元/契约测试。测试组内覆盖多个情景：

| 功能 | 实际验证 |
|---|---|
| 用户/认证/设备 | 注册、bcrypt 登录、刷新轮换、旧令牌拒绝、退出、资料、设备列表、撤销和 WS 过期关闭 |
| 好友/黑名单 | 申请/接受/拒绝、删除、备注、搜索隐私、拉黑拒绝发送和申请、近似在线查询权限 |
| 单聊/会话 | 24 个并发创建请求返回同一会话；分页、置顶/免打扰标志、隐藏及新消息取消隐藏、清空只影响本人 |
| 消息可靠性 | 20 次并发重试同一 ID 仅得到序号 1；20 条不同消息得到连续序号；不同内容冲突；人为 SQL 失败时消息和序号整体回滚，无 ACK |
| 消息内容 | 中文搜索、分页、引用、成员 mentions、图片、WAV 语音、普通文件、全体提醒权限、他人文件引用拒绝 |
| 群组权限 | 邀请/申请/审批、角色提升、管理员越权拒绝、全员/成员禁言、新成员不可见旧历史、转让、退出、移除、解散 |
| 读/送达/删除/撤回 | 已读单调推进、不接受越界游标、设备送达记录、未读与个人删除一致、撤回窗口、管理员撤回、清空边界 |
| 可靠恢复 | Redis 发布失败被记录并恢复；持久化事件可补拉；事件过期返回 410，快照恢复；重复通知提示不创造新事件 |
| 实时/多实例 | 两个真实 HTTP/WS 实例之间投递、同用户多设备收到事件和已读、撤回补拉、节点退出后切换、群撤权立即阻止旧连接发送 |
| 文件 | 实际 MinIO PUT/GET、HTTP 文件流、字节内容校验、归属和访问权限、伪装 MIME 拒绝、大小限制、头像、未完成/未引用清理 |
| 离线通知 | 本地可查询持久化通知、job_id 去重、暂时失败重试、重试耗尽进入 failed、失效设备停用 |
| 安全/连接 | HTTP/WS 越权、CORS/Origin、登录真实 HTTP 429、未知身份字段拒绝、受信代理边界、64KiB 帧限制、有限输出队列断开 |

背压测试使用真实 WebSocket 连接并确定性填满队列，验证连接取消；不是“几万慢客户端”的容量实验。权限逻辑的 HTTP/WS 入口复用同一服务。

## 容器故障与无前端演示

`cmd/demo` 在两个 API 容器上完成：两个用户注册/登录 → 好友 → WebSocket 私聊 → 服务端 ACK → 设备送达 → 用户已读 → 第二设备同步 → 断线补拉/撤回 → 群邀请与 @全体 → 群已读人数。

`scripts/test-node-failure.sh` 实际向 **harbor-im 的 api2** 发送 SIGKILL，原连接中断后改连 api1，补齐消息与撤回并继续群聊，结束时自动重启 api2。执行通过：[原始演示/故障日志](evidence/node-failure.txt)。没有杀掉或修改现有电商容器。

两个 API 的 readyz 均返回 ready，Worker metrics 可访问，测试后 Outbox pending 为 0：[运行容器](evidence/compose-ps.txt)、[Worker 指标](evidence/worker-metrics.txt)。

## 实测压测

负载为**一个发送者向一个会话发送 HTTP 文本消息**，走认证、Redis 限流、MySQL 消息/事件/Outbox 提交；两个 API 和 Worker 均运行，但负载只打 API 1。接收者不保持 WebSocket；排除账号准备时间，没有测量移动网络、群广播、大文件或长连接上限。

| 时间（Asia/Shanghai） | 请求数 | 并行请求 | 总耗时 | 吞吐 | p50 | p95 | p99 | 失败 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-11-07 00:55 | 300 | 8 | 2.614 s | 114.77 次/s | 69.54 ms | 82.41 ms | 89.93 ms | 0 |
| 2026-11-07 00:57 | 600 | 32 | 4.592 s | 130.66 次/s | 245.13 ms | 286.76 ms | 297.84 ms | 0 |

原始 JSON：[300/8](evidence/load-300-c8.json)、[600/32](evidence/load-600-c32.json)。单会话顺序锁和用户事件锁会串行化写入，所以加并发会增加排队延迟。不能用这些数据推导“支持 N 万用户/连接”。

复现：

```bash
go run ./cmd/load -n 300 -c 8
go run ./cmd/load -n 600 -c 32
```

每次生成独立账号与会话并保留测试数据供检查。默认用户限流 1000/分钟，所以脚本单次最多 900 条，不通过关闭限流制造不真实结果。

## 备份恢复

实际执行 backup-mysql.sh，并将导出恢复到全新的 harbor_restore_test 库；源/目标消息各 906 条，用户各 8 条：[比对结果](evidence/mysql-restore.txt)。恢复没有写回 harbor，也没有改动 harbor_test 或现有电商数据库。

此验证覆盖 SQL 导出和还原，不等同于完整异地灾备演练。MinIO 卷快照/对象版本恢复、跨区域恢复、MySQL 主从切换和 RPO/RTO 仍需在真实基础设施上测试。

## 明确未验证或需外部配置的部分

- APNs/FCM 真实手机推送没有实现或验证，当前提供方是本地持久化适配器；接口、重试和失效设备逻辑已实现。
- TLS/WSS 反代配置与部署步骤已提供，但没有用户域名/证书，未做公网证书签发和外部 TLS 端到端验收。
- 本地源码镜像构建、scratch 镜像和完整 Compose 启动已执行；Dockerfile 的 Go 基础镜像多阶段分支未在本机额外拉取执行，使用了已安装 Go 的等效构建入口。
- MinIO 是归档的社区源码；生产托管存储、对象版本恢复、跨机房灾备未验证。
- 未做长时间 soak、超大群广播、十万连接、恶意流量全面渗透测试或生产级容量认证。
- 未实现本需求之外的前端、实时通话、端到端加密、内容审核、密码找回或邮箱/手机号验证。

这些边界不会被本地适配器或短时压测伪装成生产服务能力。
