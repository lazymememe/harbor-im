# Kafka / gRPC 接入验证

> 历史测试记录。文中以文件路径标注的原始日志与数据由测试脚本在本地生成。

> 历史接入验收：后续已移除本地/Redis事件兼容模式，并将Gateway的数据库访问收拢到业务服务。当前实现见 [网关职责重构](verification-gateway.md)。

日期：2026-11-12（Asia/Shanghai）。已修改源码、构建并部署本项目本地 Compose；原有业务数据保留，未新增数据库迁移。新增 Kafka/gRPC 依赖是真实调用链，非仅添加依赖。接入和边界见 [Kafka/gRPC](kafka-grpc.md)。

## 自动测试

- 全项目 go test -race -count=1 ./... 通过，包含 int64 精度/结果形状、非法 Kafka 配置启动校验及原有单元/契约测试。日志（`evidence-kafka-grpc/unit-race.txt`）
- go vet ./... 通过。日志（`evidence-kafka-grpc/vet.txt`）
- 原业务真实 MySQL/Redis/MinIO 与 WebSocket 集成/race 通过，包执行约43.31秒。日志（`evidence-kafka-grpc/integration-race.txt`）
- Kafka/gRPC 专项集成/race 通过，包执行约9.21秒。日志（`evidence-kafka-grpc/distributed-race.txt`）
- Shell 语法、Compose 配置、文档链接和源码格式检查通过。测试只清理 harbor_test，Kafka专项使用随机topic/namespace；没有复用其他项目数据。

专项覆盖：

| 场景 | 验证 |
|---|---|
| 服务鉴权 | 无凭据/错误凭据拒绝，非法命令拒绝，期限传播 |
| 广播 | 两个独立消费组都收到同一提示 |
| 消费者重启 | 使用相同组重新启动后继续收到新提示 |
| 重复提示 | 允许重复派发提示，不创建额外持久化事件 |
| 发布故障 | 不可达生产端点使 Outbox 保持 pending 并记录 kafka_publish_failed，恢复端点后 done |
| HTTP/WS | 两个网关经真实TCP gRPC调用业务服务，并断言两节点Kafka消费计数均增长 |
| 无消费连接 | Kafka消费端点不可达，WebSocket仍由每秒数据库补拉恢复消息 |
| 文件 | 经RPC检查附件状态和权限，真实S3上传下载字节一致 |
| 业务服务故障 | 停止gRPC服务后503/504，不绕过RPC在本地注册用户 |

## 本地部署与故障演练

新镜像已部署至 api、api2、business、worker；Kafka为本项目独立KRaft容器及数据卷。两个API、Worker和业务运维的readyz全部ready。运行容器（`evidence-kafka-grpc/compose-ps.txt`）、就绪（`evidence-kafka-grpc/ready.txt`）、构建（`evidence-kafka-grpc/build.txt`）

- 双节点CLI演示通过：注册、好友、发送ACK、设备送达/已读、多设备恢复、撤回、群聊。演示（`evidence-kafka-grpc/demo.txt`）
- 对本项目api2执行SIGKILL，改连api1补拉消息/撤回并继续群聊，随后自动重启api2。节点故障记录（`evidence-kafka-grpc/node-failure.txt`）
- 实际停止本项目Kafka后再次完整演示通过，broker离线时有27条pending和1条processing任务；重新启动Kafka后pending和processing均为0，未出现failed任务。两个网关随后恢复实际Kafka消费，而不只是数据库轮询。停机演示（`evidence-kafka-grpc/broker-outage.txt`）、离线指标（`evidence-kafka-grpc/broker-outage-metrics.txt`）、恢复指标（`evidence-kafka-grpc/broker-recovery-metrics.txt`）

最终源码包含额外Kafka配置启动校验，回归后再次构建部署并运行演示；以下指标来自最终容器，重建使计数器重新开始，不能与前一次停机演练的累计计数相减。

| 最终指标快照 | 值 |
|---|---:|
| API1 Kafka消费提示 | 28 |
| API2 Kafka消费提示 | 28 |
| Worker Kafka确认发布 | 28 |
| 业务服务已鉴权RPC调用（含Ready） | 45 |
| Outbox pending / processing / failed | 0 / 0 / 0 |

API1指标（`evidence-kafka-grpc/api1-metrics.txt`）、API2指标（`evidence-kafka-grpc/api2-metrics.txt`）、Worker指标（`evidence-kafka-grpc/worker-metrics.txt`）、业务服务指标（`evidence-kafka-grpc/business-metrics.txt`）。两个消费组offset/lag见 api1（`evidence-kafka-grpc/group-api1.txt`）、api2（`evidence-kafka-grpc/group-api2.txt`）。提示计数不是独立消息数或用户已读数；重放可能使消费计数超过唯一提示数。

## 范围

本地Kafka是单broker、1副本，业务服务是单实例；不宣称生产高可用。生产Kafka的SASL/TLS、跨机gRPC TLS、集群灾备和本次新拓扑的容量压测尚未验证。protobuf使用JSON命令信封，尚未将所有业务操作改为独立强类型消息。网关仍有共享MySQL/Redis/S3访问，附件字节不经gRPC；外部手机推送仍未接入。此前Worker性能数据保持历史版本标签，不作为本次Kafka/gRPC拓扑的性能结论。

环境和指标汇总（`evidence-kafka-grpc/summary.json`） · 源码/二进制校验和（`evidence-kafka-grpc/source-sha256.txt`）
