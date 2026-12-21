# Worker agilePool 改造与性能验证

> 历史测试记录。文中以文件路径标注的原始日志与数据由测试脚本在本地生成。

> 最终选型：生产源码现已改为固定原生 worker（Outbox 4 / 通知 8），agilePool 依赖已移除。以下是切换前的历史测试记录；其中“当前”指当时被测版本。性能测试源码、旧调度器、依赖文件和脚本已保存至 [复现归档](evidence-worker-pool/reproduction/README.md)，不参与日常构建。原始数据保持不变。


本次仅将 Outbox 与设备通知的消费调度接入 agilePool v2.1.2。默认执行并发分别为 4/8，通过 OUTBOX_CONCURRENCY、PUSH_CONCURRENCY 设置（1–64）；生产依赖中的其他版本不变。WebSocket 长连接循环、消息事务及数据库租约/重试逻辑保持原实现。源码已修改，运行中的 API/Worker 镜像尚未重新构建部署。

最终原生 Worker 已通过全项目 race、真实 MySQL/Redis/MinIO 与 WebSocket 集成/race 及 go vet，集成包约 41.35 秒：单元/race（`evidence-native-worker/unit-race.txt`）、集成/race（`evidence-native-worker/integration-race.txt`）、go vet（`evidence-native-worker/vet.txt`）、最终源码校验和（`evidence-native-worker/source-sha256.txt`）。

## 结果

| 场景 | 旧串行任务/秒 | 原生并发任务/秒 | agilePool任务/秒 | 相对旧串行 | 相对原生并发 |
|---|---:|---:|---:|---:|---:|
| Outbox：1000 条 | 147.68 | 464.28 | 439.27 | 2.97 倍 | -5.4% |
| 本地通知：200 条 | 88.43 | 530.92 | 431.21 | 4.88 倍 | -18.8% |
| 通知 + 10ms 模拟延迟：200 条 | 41.36 | 296.03 | 266.83 | 6.45 倍 | -9.9% |

数值为三次测试的吞吐中位数。受控并发明显快于旧串行调度；本次 agilePool 比同并发原生 worker 慢约 5%–19%，没有证明池本身优于固定 worker。收益主要来自增加独立任务并行度。可保留 agilePool 统一调度；若目标仅是当前队列的吞吐与简单性，固定数量原生 worker 同样值得选择。

| 场景 | 旧串行累计分配 MB / 峰值协程 | 原生并发 | agilePool |
|---|---:|---:|---:|
| outbox | 8.20 / 22 | 8.11 / 37 | 8.48 / 45 |
| push_local | 4.08 / 24 | 3.94 / 40 | 4.12 / 47 |
| push_10ms | 4.41 / 23 | 4.04 / 41 | 4.32 / 46 |

分配量是单个批次进程累计分配量的中位数，包含测试轮询及调度开销，不是常驻内存。协程是各模式三轮中观测到的进程峰值，包含数据库和 Redis 客户端，采样可能遗漏瞬时峰值。agilePool 在本次测试中没有带来资源占用优势。所有样本数据库连接池等待次数均为 0。

## 波动流量补测

新增“低谷 → 突发 → 低流量 → 再次突发 → 低谷”对比，详见 [补测报告](worker-burst-performance.md)。同一 Worker 生命周期内的突发排空表现接近，当前 agilePool 接入没有明显低谷资源优势；本节补测不替换上面的历史批量结果。

## 方法与范围

- Go 1.27.0，真实 Docker MySQL/Redis；环境见 `evidence-worker-pool/environment.json`。独立运行本轮比较，未同时运行集成测试，现有开发服务仍在运行。
- 使用专用 harbor_worker_test 数据库和随机 Redis 命名空间，不修改 harbor 开发数据。复现前删除专用库的 outbox/push_jobs/local_notifications；不会重置其他数据库。
- 旧串行调度器从改动前源码原样提取到 worker_baseline_test.go，保留在测试文件；完整改动前 Worker（`evidence-worker-pool/worker-before.txt`） 可核对。原生并发参照为固定 4 条 Outbox / 8 条推送循环，使用相同 WorkOutbox/WorkPush、任务期限和空轮询间隔。
- 每种场景、每种模式执行三次，轮换运行顺序。所有模式均在测量前预置任务，计时包含调度器冷启动和排空任务时间，不包括注册、迁移、消息生成；没有专门预热。
- Outbox 真实领取租约、发布 Redis、条件更新数据库；批量预置的是发布任务，不测消息发送事务与客户端接收。
- 通知使用真实业务消息、权限检查、Redis 在线检查和本地提供方持久化；延迟场景在提供方中增加可取消的 10ms 等待，模拟外部网络延迟，不代表真实 APNs/FCM 性能。
- 每 5ms 查询排空状态，所有任务最终 done、attempts=1；逐任务核对通知提供方调用次数为 1，没有重复调用和遗漏。每批次结束取消并等待 Worker 退出。这里不宣称外部推送端到端 exactly-once。
- 本轮共 27 个批次，任务检查全部通过。短时批量测试不证明持续生产吞吐；没有测试 HTTP 发消息 QPS、WebSocket 连接容量、空闲数据库成本或故障下尾延迟。

## 并发与恢复约束

每个队列的已提交未完成任务最多为执行并发的两倍，超出部分留在数据库；执行开始才领取 30 秒租约，避免内存排队导致租约过期。agilePool 不做内部重试，继续由数据库 attempts、available_at、lease_token 控制恢复。两类队列各有自己的池，清理仍独立执行。

默认扩容的多窗口中位数对首个阻塞任务响应不足，新增并发测试曾暴露这一问题；最终使用一个近期样本窗口与 backlog 权重 1，验证可实际并行执行并在取消后排空。增加并发也增加空闲 SQL 查询，需要结合连接池和数据库预算配置。

## 历史复现与正确性检查

```bash
./scripts/bench-worker.sh
make test
make integration
make vet
```

性能脚本使用非 race 构建；正确性单独使用 race 构建验证。已通过：全项目 go test -race、真实 MySQL/Redis/MinIO 与 WebSocket 集成/race、go vet、脚本语法检查；覆盖并发上限、取消排空、配置校验、租约过期重领、旧租约写回拒绝、关闭推送、token 轮换和慢推送不阻塞 Outbox。

27 组原始结果与中位数（`evidence-worker-pool/results.json`） · 性能原始日志（`evidence-worker-pool/benchmark.txt`） · 集成/race（`evidence-worker-pool/integration-race.txt`） · 单元/race（`evidence-worker-pool/unit-race.txt`） · 源码校验和（`evidence-worker-pool/source-sha256.txt`）
