# 1.1 改进验收记录

> 历史测试记录。文中以文件路径标注的原始日志与数据由测试脚本在本地生成。

本轮聚焦读写锁范围、Worker 调度与租约、关闭推送、会话排序及关键业务类型，并增加多版本迁移、脱敏诊断和快速学习文档。原始 1.0 证据保留在 `docs/evidence`；本轮证据在 `docs/evidence-v2`，不混用旧压测结果。

## 改进与验证

| 改进 | 实际验证 |
|---|---|
| 只读请求不争会话排他锁 | 另一事务持有会话写锁并准备移除成员时，历史查询在限定时间内读到合法快照；移除提交后新请求 403 |
| 推送关闭 | 清空 token 取消 queued/in-flight 租约，不再创建新任务；慢提供方不持有 SQL 锁阻止关闭 |
| token 版本保护 | 旧 token 的 InvalidDevice 响应不禁用新 token，任务改用新 token 重试 |
| 任务租约 | 过期租约可重领，旧 token 的完成写回不生效 |
| 多 Worker 争抢 | 12 个并发领取请求仅一个获得同一任务的有效租约 |
| 独立调度 | 推送提供方阻塞时 Outbox 仍继续完成发布，取消后 Worker 正常退出 |
| 排序与游标 | 置顶优先、最近消息优先、稳定 keyset；顺序变化返回 list_changed；跨账号游标拒绝 |
| 多版本迁移 | v1→v2、重复执行、模拟 DDL 已提交但记录中断后的恢复均通过 |
| 关键类型 | 会话/成员权限/发送命令/ACK/租约/分页为显式类型，消息规范化不修改调用方 slice |

全套真实 MySQL/Redis/MinIO + WebSocket E2E + Go race 通过。集成主体约 **41.39 秒**，包执行约 **42.43 秒**；包含原有 11 个功能组、本轮 8 个新增情景，以及 8 个单元/契约测试。

- 完整集成/race 输出（`evidence-v2/integration-race.txt`）
- 单元/race 输出（`evidence-v2/unit-race.txt`）
- gofmt、go vet、shell 和 OpenAPI 检查（`evidence-v2/static-checks.txt`）

OpenAPI 1.1.0：50 个路径、59 个操作、63 个 schema；定义和内部引用校验通过，在线文件与交付文件逐字节一致。

## 实际升级

升级前已备份数据库和旧源码。停止本项目 API/Worker 后执行 002 增量迁移，再启动新版本。升级前后用户数 **10→10**，消息数 **909→909**，没有删除业务数据；后续演示/压测会继续产生新的测试账号与消息。

- 迁移与重启日志（`evidence-v2/upgrade.txt`）
- 保留数据计数（`evidence-v2/preserved-data.txt`）
- 已应用版本 1、2（`evidence-v2/schema-versions.txt`）
- 最终容器（`evidence-v2/compose-ps.txt`）

两个 API 与 Worker 就绪检查均返回 ready。最终目录直接运行 CLI 演示成功，并再次对 api2 执行 SIGKILL、在 api1 恢复消息/撤回/群聊后重启 api2：

- 演示输出（`evidence-v2/demo.txt`）
- 节点恢复演练（`evidence-v2/node-failure.txt`）
- Worker 指标（`evidence-v2/worker-metrics.txt`）

## 本轮实测

与首版使用同一台 Linux amd64 / i7-14650HX / 24 逻辑 CPU / 约 14 GiB 内存的开发机器。Go 1.27.0、真实 Docker MySQL/Redis/MinIO、双 API + Worker。

单会话、HTTP 文本持久化发送，300 条、8 并发：

| 指标 | 结果 |
|---|---:|
| 总耗时 | 2.485 秒 |
| 吞吐 | 120.71 次/秒 |
| p50 | 65.724 ms |
| p95 | 80.194 ms |
| p99 | 84.339 ms |
| 失败 | 0 |

原始 JSON（`evidence-v2/load-300-c8.json`），时间为 2026-11-07 01:45（Asia/Shanghai）。这是一次短时验证，不足以断言性能提升，也不是 WebSocket 容量测试。

## 兼容变化与剩余范围

会话列表现在返回 `data.items/next_cursor/has_more/revision`，使用 cursor 参数；发生排序变化返回 409 list_changed。其他接口保持原形状，详见 [升级说明](upgrade-1.1.md)。

未在本轮实现：按用户合并 WS 轮询、搜索/未读大数据优化、分批快照恢复、全部业务 DTO/显式错误重构、真实 APNs/FCM、外部 TLS 与生产灾备。任务已进入外部推送平台后仍可能到达设备，取消队列不能保证撤回外部副作用。
