# 收件人正文 P99 ≤ 50ms：优化与完整复测

> 历史测试记录。文中以文件路径标注的原始日志与数据由测试脚本在本地生成。

2026-11-28，本地真实依赖测试。最终代码在 **5000 在线、每秒200条、60秒固定12000条** 的场景下，正文端到端 **P95 37.318ms、P99 46.289ms**，严格预算检查通过。

正文端到端从发送端发出前开始计时，直到收件人收到WebSocket事件、通过HTTP取得正文并核验身份、消息ID、序号和内容。它包含通知、客户端排队和HTTP耗时，不是只有服务端处理时间。所有12000条均计入，包括第一条和慢请求；没有截掉冷启动尾部或失败样本。

## 与优化前对比

基线为本轮优化前已保存的完整 [5000在线测试](../evidence-outbox-5000-20261128/RESULTS.md)，当时已经启用Outbox直接投递。两组均为12000条，双网关各2500连接、2500组跨网关私聊，双方收到事件后都取正文，正文获取协程数256。无回执、附件或群聊负载。

| 延迟 ms | 优化前 P95 | 优化前 P99 | 最终 P95 | 最终 P99 |
|---|---:|---:|---:|---:|
| 持久化 ACK | 178.087 | 431.925 | 26.179 | 32.088 |
| 收件人收到事件 | 356.902 | 705.870 | 33.595 | 41.501 |
| 收件人取得正文，端到端 | 678.055 | 1161.734 | 37.318 | 46.289 |
| 正文 HTTP 请求 | 311.349 | 651.867 | 5.557 | 7.811 |

正文P99下降约96.0%。这是同一负载与资源配置下的本机前后实测；宿主机其他进程、缓存和调度仍会影响结果，不能把总收益单独归因于某一项改动。

## 有效改动

1. 空的同步轮询改为一次实时授权及游标查询，省掉显式事务和多次往返。再用两个固定处理协程合并同时到达的查询，队列1024、每批最多128、窗口1ms。每批查当前数据库，鉴权结果不跨批缓存。
2. `message.get` 用单条SQL同时读取会话、当前成员、历史边界、个人删除记录及正文；独立Authenticate也改为一次实时查询。所有应用连接显式使用REPEATABLE-READ；写操作仍保留原事务鉴权和锁。
3. Kafka生产批次等待从10ms缩为1ms；消费者派发提示后每100ms合并提交offset，消除逐条等待协调器的往返。RequireAll、持久化ACK、MySQL事件游标、重放与每秒补拉仍保留。
4. Kafka初始化使用实例自己的metadata transport，创建topic后等待分区leader就绪。真实重启回归发现的旧metadata/首次发布竞态已修复。

Outbox仍随消息事务提交，JSON直接投递沿用已有租约隔离及失败扫描恢复。没有把正文塞进Kafka或WebSocket，也没有减少补拉频率、关闭限流或放松鉴权。设置 `SYNC_LOOKUP_BATCHING=false` 可关闭查询合批。

## 完整运行记录

以下均为200条/秒、固定12000条的完整运行。50.813ms也按未达标处理，没有四舍五入为50ms。

| 阶段 | 正文 P95 ms | 正文 P99 ms | 50ms预算 |
|---|---:|---:|---|
| current-full（`current-full/summary.json`） | 42.475 | 57.309 | 未达到50ms |
| message-read-full（`message-read-full/summary.json`） | 39.335 | 50.813 | 未达到50ms |
| auth-read-full（`auth-read-full/summary.json`） | 41.302 | 54.852 | 未达到50ms |
| batched-sync-full（`batched-sync-full/summary.json`） | 38.744 | 48.165 | 通过 |
| batched-sync-repeat（`batched-sync-repeat/summary.json`） | 36.926 | 45.827 | 通过 |
| final-full（`final-full/summary.json`） | 31.041 | 41.406 | 通过 |
| final-snapshot-full（`final-snapshot-full/summary.json`） | 37.318 | 46.289 | 通过 |

前两轮合批结果分别为48.165ms、45.827ms；修复Kafka初始化后的复测为41.406ms。最后一轮46.289ms包含显式数据库会话隔离级别设置，代表最终源码。全部完整运行均交付12000条并通过正确性检查。诊断用的 `*-short` 是2000条/10秒小循环，保留其失败结果，但不与12000条混合计算分位数。GC诊断未证明GC是主要原因。

## 正确性与回归

最终12000条全部收到持久化ACK和收件人正文；最终在线5000。发送错误、同步错误、正文错误、重复、丢弃、异常断连均为0；24000条用户事件直接投递，回退0，Outbox积压0，正文队列0。

最终真实MySQL/Redis/MinIO/Kafka的 `internal/im` 测试和race检查通过，见 `safety/race.txt`。覆盖撤销/刷新/过期令牌、用户游标隔离、清空历史、个人删除、后加入成员、退群/解散权限、一致快照、Kafka重启/重复/不可用补拉及事务恢复。仅对隔离测试库将数据库全局默认设为READ-UNCOMMITTED，确认应用连接仍为REPEATABLE-READ。全项目 `go vet` 通过；Shell/Python语法、gofmt和diff检查通过。

Python助手未配置而跳过；需专用数据库开关的独立Outbox/Push集成和微基准未在本轮race命令中启用，不将它们算作通过。直接Outbox此前专门验证见 [直接投递测试](../evidence-outbox-direct-20261128/RESULTS.md)，本轮真实压测覆盖24000次成功直接投递，单元测试覆盖有界队列、失败与租约隔离。

回归期间还修正了测试夹具就绪检查：MySQL必须在TCP端口和目标库实际可查询后才算就绪，避免初始化临时socket造成假就绪。此前失败日志保存在safety目录，没有删掉失败记录。

## 内存约束与清理

每个Go进程维持GOMAXPROCS=2、GOMEMLIMIT=192MiB、GOGC=50；没有靠提高进程CPU或内存预算取得结果。依赖硬上限仍为MySQL640MiB、Kafka768MiB、MinIO256MiB、Redis64MiB，容器没有额外Swap额度。构建与依赖启动分阶段进行，Go临时文件位于磁盘，避免填满tmpfs。

最终负载五个Go进程（包括发生器）采样合计峰值RSS **608.18MiB**，不包含依赖容器；宿主机最低可用内存 **3031.26MiB**。进程组上限1GiB，可用内存低于1.5GiB或运行超过180秒时终止；本轮未触发保护。真实race测试进程峰值98.27MiB。详细记录见各阶段 `*-resources.json`。

隔离测试容器、测试卷、网络和含临时凭据的工作目录已清理；没有重启、替换或部署已有应用服务，没有操作开发数据库。

## 复现与边界

```bash
BENCH_BODY_P99_MS=50 bash scripts/test-outbox-5000.sh direct
python3 scripts/check-message-latency.py docs/evidence-p99-50ms-20261128/final-snapshot-full/summary.json --p99-ms 50
bash scripts/test-message-read-safety.sh
```

脚本使用专用端口和一次性依赖，不应与另一个mysqlbench同时运行。原始数据在 `final-snapshot-full/load.jsonl`、`messages.json`、各服务metrics/log和源码SHA256清单；根目录 `summary.json` 是最终完整结果副本，`comparison.json` 保留完整阶段对比。

最终最大正文延迟80.352ms：本次达到 **P99 ≤ 50ms** 的测试目标，不表示每条消息都≤50ms，也不表示附件、群聊或其他机器负载自动满足相同预算。
