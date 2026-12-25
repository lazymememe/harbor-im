# Harbor IM 压测摘要

以下为历史版本的本机实测，不代表当前版本的性能承诺或生产容量。各轮分位数独立统计，不合并样本。

## 跨网关私聊

双网关共 5,000 个 WebSocket 连接，组成 2,500 对跨网关私聊。每秒发送 200 条文本，持续 60 秒，共 12,000 条。三个指标都从发送前开始计时，分别截止到事务提交后收到 ACK、收件人收到事件、收件人通过 HTTP 取得并校验正文。各列不能相加。

| 测试轮次 | ACK P99 | 事件 P99 | 正文 P95 | 正文 P99 |
| --- | ---: | ---: | ---: | ---: |
| [2026-11-28 最终快照][snapshot] | 32.088 ms | 41.501 ms | 37.318 ms | 46.289 ms |
| [2026-11-30 最终复测][repeat] | 29.706 ms | 33.916 ms | 29.914 ms | 38.317 ms |

两轮均收到全部 ACK，核验了全部正文，Outbox 最终排空。两轮正文 P99 均低于 50 ms，但 11 月 30 日复测仍未达到 15 ms 的目标。200 条/秒是设定的发送速率，不是系统吞吐上限。

## 500 人热点群

[2026-12-18 对照测试][batch]在同一版本上比较单条和批量事务。单群每轮发送 200 条文本，每次并发 8 条。MySQL 8.4 限制为 1 CPU、512 MiB。两种模式交替运行，各去掉一轮预热，取后三轮中位数。

| 指标 | 单条事务 | 批量事务 |
| --- | ---: | ---: |
| 持久化吞吐（条/秒） | 37.705 | 73.184 |
| ACK P95 | 222.646 ms | 151.611 ms |
| ACK P99 | 259.402 ms | 221.247 ms |
| 事务数 | 200 | 25 |

批量事务将持久化吞吐提高约 94%，ACK P95 降低约 32%。测试只覆盖业务服务与 MySQL，不包含向群成员投递的时间。

## Worker

[积压测试][worker]取三轮吞吐中位数（任务/秒）。同一行的两种实现使用相同并发度。

| 队列 | 并发 | 固定 worker | agilePool |
| --- | ---: | ---: | ---: |
| Outbox，1,000 个任务 | 4 | 464.28 | 439.27 |
| 本地通知，200 个任务 | 8 | 530.92 | 431.21 |

固定 worker 在积压时吞吐更高。[双突发补测][burst]中，两种实现的排空时间接近，未观察到 agilePool 有稳定的资源优势。

## 复测入口

- 私聊：参见[双网关压测脚本](../../scripts/test-outbox-5000.sh)。
- 群聊：参见[批量发送性能测试](../../internal/im/send_batch_integration_test.go)及[原始复测步骤][batch]。测试会清表，只能使用独立、可丢弃的测试库和临时凭据。

[snapshot]: https://github.com/lazymememe/harbor-im/blob/5bf36f06e05096a51000a2702909fcd7f668ad39/docs/evidence-p99-50ms-20261128/RESULTS.md
[repeat]: https://github.com/lazymememe/harbor-im/blob/5bf36f06e05096a51000a2702909fcd7f668ad39/docs/message-latency-20261130.json
[batch]: https://github.com/lazymememe/harbor-im/blob/5bf36f06e05096a51000a2702909fcd7f668ad39/docs/evidence-send-batching-20261218/RESULTS.md
[worker]: https://github.com/lazymememe/harbor-im/blob/5bf36f06e05096a51000a2702909fcd7f668ad39/docs/worker-performance.md
[burst]: https://github.com/lazymememe/harbor-im/blob/5bf36f06e05096a51000a2702909fcd7f668ad39/docs/worker-burst-performance.md
