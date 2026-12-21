# 网关职责收拢与单一路径验证

> 历史测试记录。文中以文件路径标注的原始日志与数据由测试脚本在本地生成。

> 本文记录历史版本的实现。当前版本已删除通用 Input 和 Service/Gateway.Execute，业务入口使用操作专属 Command 和具名方法。
本轮按“先理顺gRPC职责、减少运行模式”的范围修改，不新增基础设施，继续保留已要求的Kafka/gRPC。已构建并更新本项目本地容器；客户端HTTP/WS和数据库schema不变。源码和二进制校验和见 source-sha256（`evidence-gateway/source-sha256.txt`）。

## 最终职责

- Gateway：协议解析、连接管理、限流、Redis在线状态、S3字节代理。类型没有DB字段，不打开SQL连接；Compose网关不注入MYSQL_DSN。实际运行环境已核对。角色环境键检查（`evidence-gateway/role-env.txt`）
- Service：会话鉴权、消息/好友/群权限、附件状态和业务事务。上传失败通过业务RPC执行file.reset，校验文件归属后条件重置，不再由网关直写数据库。
- Worker：保留固定原生消费者、Outbox、任务租约及重试；Kafka是唯一持久化事件唤醒通道。Redis只保留限流和在线状态。
- 网关构造时必须提供GRPC_BACKEND和Kafka配置，当时的Service.Execute仅执行本地业务函数，不再根据remote字段切换。已删除Redis事件发布分支、可变ConnectRPC和本地HTTP网关模式。

运行拓扑固定为 Gateway → gRPC → Service、Worker → Kafka → Gateway。业务模块的单元测试直接调用Service不属于另一套生产运行模式；所有HTTP/WS测试都经过TCP gRPC。

## protobuf 接口

消息发送使用SendMessage，包含明确的会话/客户端消息ID、类型、文本、附件、引用、mentions字段；ACK中的ID和序号均为int64。SyncEvents明确表达游标、高水位和事件列表。通用Execute拒绝这两类操作，避免维护两种RPC表达。

其他管理/查询仍使用Execute JSON信封，同步事件data仍是JSON；尚未全面重写业务DTO。JSON数字解码保留精度，专项测试实际发送超过2^53的事件游标与资源ID验证无损，而非只测试转换函数。

## 自动验证

- 全项目go test -race -count=1 ./...、go vet通过。单元/race（`evidence-gateway/unit-race.txt`）、vet（`evidence-gateway/vet.txt`）
- 真实MySQL/Redis/MinIO/Kafka/gRPC与WebSocket完整回归通过，包约48.00秒。完整集成（`evidence-gateway/integration-race.txt`）
- 专项分布式/race通过，包约14.43秒。专项（`evidence-gateway/distributed-race.txt`）
- 构造网关时使用故意非法的SQL DSN仍成功，并确认不保留该值；缺失远程业务或Kafka配置拒绝启动。
- typed发送重试返回同一消息ID，内容冲突409；typed同步游标、事件序号和data内资源ID超过2^53时保持精确。
- 伪造图片上传失败后业务RPC将状态恢复pending，其他用户不能重置文件。
- 原有Kafka广播、消费者重启、发布失败重试、消费者不可达时补拉、附件上传下载，以及业务服务不可用时禁止本地回退均通过。

## 部署验证

重建镜像前保留旧镜像，停止本项目应用角色后统一更新内部协议版本，避免混用旧RPC；基础数据服务和数据卷保留。两个API、Worker、业务服务均ready。容器（`evidence-gateway/compose-ps.txt`）、ready（`evidence-gateway/ready.txt`）、构建（`evidence-gateway/build.txt`）

实际CLI演示和仅针对本项目api2的SIGKILL恢复演练通过，覆盖私聊、群聊、已读、多设备补拉、撤回和重连。演示（`evidence-gateway/demo.txt`）、节点恢复（`evidence-gateway/node-failure.txt`）

| 最终指标快照 | 值 |
|---|---:|
| API1消费提示 | 84 |
| API2消费提示 | 39 |
| Worker确认发布 | 84 |
| 业务RPC请求（含Ready） | 157 |
| Outbox pending / processing / failed | 0 / 0 / 0 |

网关不再暴露依赖SQL查询的队列指标；队列指标由业务服务和Worker提供。提示计数包含重放，不能当作独立消息数。API1（`evidence-gateway/api1-metrics.txt`）、API2（`evidence-gateway/api2-metrics.txt`）、Worker（`evidence-gateway/worker-metrics.txt`）、业务服务（`evidence-gateway/business-metrics.txt`）。两个消费组的位点见 api1（`evidence-gateway/group-api1.txt`）、api2（`evidence-gateway/group-api2.txt`）。

## 保留的取舍

逐连接每秒补拉、按用户生成群事件、各网关独立消费组广播、会话列表revision严格分页仍是现有实现。本轮没有进行容量压测或宣称性能提升；业务服务和Kafka仍为本地单实例，没有新增生产HA保证。下一步若继续优化，先测逐连接轮询和大群扇出的成本，再决定是否改变调度与路由。
