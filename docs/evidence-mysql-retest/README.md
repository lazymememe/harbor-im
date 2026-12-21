# 无 Raft 版本复测

2026-11-27，当前主项目的 MySQL + Outbox + Kafka 源码；未修改任何生产业务代码。新增独立压测命令、依赖配置和运行脚本。

结果见 [RESULTS.md](RESULTS.md)，与上次日志复制版的参考对照见 [COMPARISON.md](COMPARISON.md)。完整 12000 条消息的原始记录为 messages.json，独立复核为 independent-verification.json，采样为 load.jsonl，完整汇总为 summary.json，受测源码摘要为 source-sha256.txt。严格验收未通过：432 次同步 RPC 错误经重试恢复，最终所有消息完成、连接保留，不应描述为零错误通过。

硬件、Go进程限制和共享机器内存压力见 environment.json。正文延迟包含事件到达后 HTTP 获取正文及固定256并发池的排队。首次未达到5000连接的建连失败记录保留在 setup-failed-01/；正式轮次使用8个建连worker，5000连接全部建立后才发压。

复跑：在主项目根目录执行 ./scripts/test-mysql-5000.sh。脚本仅清空专用 harbor_mysql_bench 合成库，使用独立 Docker 项目 harbor-mysql-bench、端口和随机私有配置，不读取开发 .env；完成后停止专用容器并保留数据卷。逐次复跑会覆盖本目录的正式样本，请先保存需要保留的证据。
