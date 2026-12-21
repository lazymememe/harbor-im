# Outbox 直接投递：修改前后测试

日期：2026-11-28。先运行旧实现并保存 `before.txt`，再修改实现，运行 `after.txt`。已有未提交项目修改予以保留；没有重置工作区，也没有重建或重启开发服务。

## 改动

业务事务把首次租约与事件、Outbox一起提交，提交成功后非阻塞地进入64批容量的内存队列，由固定数量发送协程将完整任务JSON发给独立Worker。每批最多64条，JSON携带namespace、租约令牌以及每条任务的user_id和cursor。

Worker直接用请求内容发布Kafka，再按租约令牌和唯一键更新Outbox，不执行领取任务的SELECT、UPDATE及领取事务。该路径仅写一次完成状态。原有数据库扫描、过期租约领取、重试和最终失败记录保留。首次投递失败或丢失后，扫描在30秒租约到期后接手；明确的Kafka发布失败退避2秒。迟到请求可以产生重复提示，但不会覆盖新租约。

Compose默认启用，只有Worker安装认证HTTP入口。未设置或设空`OUTBOX_WORKER_URL`时保持纯扫描行为。不需要数据库迁移。

## 方法与范围

- 只启动一个临时MySQL 8.4容器，使用独立`harbor_outbox_test`库和独立匿名数据卷，不挂载开发数据。原开发MySQL、Redis、Kafka和MinIO均未启动。
- MySQL硬限制512 MiB、禁止额外Swap、CPU上限1核；InnoDB buffer pool为64 MiB，关闭performance_schema，最大连接16。测试连接池上限2。
- Go 1.27.0，GOMAXPROCS=2，GOMEMLIMIT=384MiB；编译并行度1。保护脚本在可用内存低于1536 MiB、进程组RSS超过768 MiB或运行超时时终止子进程组。Go内存参数是软目标，另外由保护脚本采样兜底。
- 每种场景并发2，每轮40批，先预热1轮，再测3轮。小批每批2条事件提示，大批每批64条。下表为三轮指标的中位数。
- 每批执行真实`Tx.emit`事件事务，直投组包含真实HTTP、JSON编解码和完成UPDATE。Kafka写入使用立即成功的测试适配器，两组一致。
- 扫描组在提交后立即调用原`WorkOutbox`，未计入100ms空闲轮询等待；直投组从实际提交队列取任务，通过HTTP调用Worker，并等待完成。批次循环耗时包含事件事务和该次处理的完成写入；并发扫描可能处理另一生产者的任务，因此分位数不是单个事件的端到端送达延迟。该设计隔离比较任务传递路径，不模拟异步流水线负载。
- SQL计数通过真实MySQL驱动包装器记录。结果中的查询包含事务本来就有的用户事件序号SELECT；完成校验和清理不计入。

## 结果

| 指标 | 修改前 | 修改后 | 变化 |
|---|---:|---:|---:|
| 每40批总SELECT次数 | 80 | 40 | -50% |
| 每40批事务次数 | 80 | 40 | -50% |
| 每40批Exec次数，2条/批 | 198 | 160 | -19.2% |
| 每40批Exec次数，64条/批 | 200 | 160 | -20% |
| 2条/批任务吞吐（条/秒） | 382.34 | 500.22 | +30.8% |
| 2条/批批次P50（ms） | 10.111 | 8.000 | -20.9% |
| 2条/批批次P95（ms） | 14.920 | 10.330 | -30.8% |
| 64条/批任务吞吐（条/秒） | 2909.73 | 5976.83 | +105.4% |
| 64条/批批次P50（ms） | 33.525 | 17.614 | -47.5% |
| 64条/批批次P95（ms） | 87.852 | 72.461 | -17.5% |

小批次扫描可能合并另一生产者的任务，因此实际UPDATE次数略有波动。每次直投消除了Outbox领取SELECT和领取UPDATE，事件事务内的用户SELECT继续保留。完成UPDATE仍然存在，后台补偿扫描也仍然会查询数据库。

共享开发机器的磁盘与CPU存在波动，三轮样本量小。吞吐提升只适用于本轮局部测试，不能外推为真实Kafka、消息完整事务、gRPC、WebSocket及多设备场景的提升比例，也不代表生产容量。

## 内存

| 观测 | 修改前 | 修改后 |
|---|---:|---:|
| 性能测试进程组采样峰值RSS | 25.71 MiB | 27.30 MiB |
| 性能测试期间最低系统可用内存 | 3203.33 MiB | 2975.45 MiB |
| 内存保护触发 | 否 | 否 |

MySQL容器硬上限512 MiB，测试中一次实际RSS统计约212 MiB，检查时`OOMKilled=false`。具体构建、竞态检查资源另见对应`*-resources.json`，性能测试RSS不包含MySQL或IDE进程。

额外竞态构建的早期尝试触发了768 MiB RSS保护，记录保留在`race-*-attempt-resources.json`等文件中；保护终止了构建，没有提高内存上限。后续确认峰值来自第三方Redis库的竞态编译，对该依赖单独使用`-c=1 -l`后编译通过，成功构建的一次观测峰值为636.25 MiB。最终完整竞态运行峰值397.64 MiB，最低可用内存4342.03 MiB。

这台机器的`/tmp`是tmpfs。首次编译缓存曾放在`/tmp`，后续已迁到工作区磁盘上的隐藏临时目录`output/.outbox-bench-scratch`，并清理本次遗留的内存盘构建目录。一次全包检查发现未隐藏的临时CGO文件被`./...`误识别，随后改为隐藏目录并重新验证；该次记录在`race-scratch-discovery-attempt.txt`，不作为通过证据。

## 验证与复现

`integration.txt`覆盖真实MySQL和HTTP链路：首次租约阻止扫描抢占、直接处理零SELECT/零领取事务、重复请求、旧请求无法完成已重新领取任务、Kafka失败退避、丢失投递后租约恢复、后台发送成功及Worker拒绝请求后的恢复。失效租约在测试中通过调整数据库时间模拟，无需等待30秒。

`unit.txt`覆盖提交/回滚边界、有界队列溢出、认证、namespace、批次大小、非法令牌、尾随JSON及完成写入失败。完整竞态测试见`race.txt`；`all-tests.txt`记录首次受沙箱本地监听限制失败的尝试，不作为成功证据。

最终Go测试以`-race -vet=off -ldflags=-w '-gcflags=github.com/redis/go-redis/v9=-c=1 -l' -p 1 -count=1 -timeout 60s ./...`执行，额外启用`HARBOR_OUTBOX_TEST=1`，使用上述独立MySQL库。`vet`单独运行并记录在`vet.txt`。原有需要整套Kafka、Redis和MinIO的集成/分布式测试没有启用，本次不宣称完成全链路验收。

复现时提供一个可丢弃的独立测试库，严禁使用开发库；脚本校验数据库名，清理只发生于此库。两个模式可在当前代码上复现同一负载：

```bash
export OUTBOX_TEST_DSN='root@tcp(127.0.0.1:13326)/harbor_outbox_test?parseTime=true&interpolateParams=true'
bash scripts/bench-outbox.sh poll /tmp/harbor-outbox-results
bash scripts/bench-outbox.sh direct /tmp/harbor-outbox-results
bash scripts/bench-outbox.sh test /tmp/harbor-outbox-results
```

脚本不启动服务、不会拉起整套Compose。原始结果见`before.txt`、`after.txt`和`summary.json`。
