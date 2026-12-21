# agilePool 对比实验源码归档

最终采用固定数量原生 worker，主项目已移除 agilePool 依赖。此处保存切换前的 Worker、性能测试、串行基线、Go 依赖文件及脚本，后缀 .txt 使其不参与构建。

如需重跑历史实验，在独立临时目录复制项目源码（不要覆盖当前工作目录），将本目录中每个 .txt 文件去掉后缀、把文件名中的双下划线替换为 /，恢复到临时副本的对应位置。例如 internal__im__worker.go.txt 对应 internal/im/worker.go，go.mod.txt 对应 go.mod。为临时副本配置开发环境凭据，给两份 scripts/bench-worker*.sh 添加执行权限，再运行归档中的相应脚本。

脚本仅使用独立 harbor_worker_test 数据库；两组实验不要同时运行。需要与原项目相同的 MySQL/Redis 环境。报告中的命令指此实验副本中的脚本，主项目日常构建和测试不再包含这些实验。

归档对应早期Worker实验版本；当前项目后续加入Kafka/gRPC并重构Gateway，不能直接把这些文件覆盖到最新版来保证原样复现。历史数据及源码校验和用于核对当时的实验。
