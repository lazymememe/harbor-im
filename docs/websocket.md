# WebSocket v1

连接地址：`ws://127.0.0.1:18080/v1/ws`；生产使用 `wss://im.example.com/v1/ws`。Origin 与 HTTP 使用相同允许列表。不要把访问令牌放在 query string、子协议名称或日志中。

## 认证与信封

升级成功后 5 秒内发送第一帧：

```json
{"v":1,"op":"auth","request_id":"auth-1","access_token":"<access_token>","after":123}
```

`after` 是本设备已处理的用户级事件游标。初次登录可以先 HTTP 获取 snapshot，再从 snapshot.cursor 开始；新账号也可从 0 开始。服务端响应：

```json
{"v":1,"type":"ack","request_id":"auth-1","data":{"authenticated":true,"expires_at":"2026-11-07T01:00:00Z"}}
```

后续请求统一为：

```json
{"v":1,"op":"message.send","request_id":"request-42","data":{"conversation_id":7,"client_msg_id":"device-a-0001","kind":"text","text":"你好","mentions":[12],"reply_seq":18}}
```

`request_id` 为 1–64 字符，用来关联本次请求，不承担消息幂等职责；`client_msg_id` 的幂等作用域见业务文档。客户端不能提交 sender_id、用户身份或角色来替代认证结果。 `data` 按当前 `op` 对应的专属 Command 严格解析；属于其他操作的字段或未知字段会返回 `invalid_input`，不会进入业务方法。

成功消息 ACK：

```json
{"v":1,"type":"ack","request_id":"request-42","data":{"status":"server_received","duplicate":false,"conversation_id":7,"seq":19,"message_id":80}}
```

此时 MySQL 事务已提交。ACK 可能因为网络故障丢失；原 client_msg_id 重试不会重复保存。重试若带不同内容返回冲突。ACK 与发给本人的事件可以交错出现，客户端不能依赖两个不同信封的到达先后。

一般成功操作：`{"v":1,"type":"ack","request_id":"r","data":{...}}`。失败操作：

```json
{"v":1,"type":"error","request_id":"request-42","error":{"code":"idempotency_conflict","message":"client_msg_id already used with different content"}}
```

## 支持的业务操作

HTTP OpenAPI 中非公开业务路由的 operationId 可作为 WS op，data 包含对应请求体和资源路径字段。例如 HTTP 路径中的 `{conversation_id}` 在 WS 中放入 `data.conversation_id`。注册/登录/刷新/退出使用 HTTP；二进制上传下载使用 HTTP。资料、好友、会话、群管理、消息、回执、同步、文件 metadata 和通知查询均调用同一业务服务。

| op | 关键 data |
|---|---|
| `message.send` | conversation_id、client_msg_id、kind；text/file_id/reply_seq/mentions/mention_all |
| `conversation.list` | cursor、limit；返回 items/next_cursor/has_more/revision |
| `message.history` | conversation_id、before、limit |
| `message.recall` / `message.delete` | conversation_id、seq |
| `receipt.delivered` / `receipt.read` | conversation_id、seq |
| `group.remove` / `group.role` | conversation_id、user_id；role 操作还需 role |
| `sync.events` | after、limit |
| `ping` | 空对象 |

接收设备明确送达：

```json
{"v":1,"op":"receipt.delivered","request_id":"received-19","data":{"conversation_id":7,"seq":19}}
```

用户实际看过消息：

```json
{"v":1,"op":"receipt.read","request_id":"read-19","data":{"conversation_id":7,"seq":19}}
```

两种回执都返回已保存的 read_seq / delivered_seq。服务端写入 TCP 成功、收到 WebSocket pong 或发送事件均不自动认定为用户已读。

## 服务端事件

```json
{
  "v":1,
  "type":"event",
  "event_id":124,
  "event":{
    "seq":124,
    "event_id":124,
    "kind":"message.created",
    "data":{"conversation_id":7,"seq":19},
    "created_at":"2026-11-07T00:00:00Z"
  }
}
```

事件是持久化的**状态变更通知**。收到 message.created 后通过 `message.get` 或历史 API 取消息正文；收到撤回通知立即移除本地正文，然后刷新对应消息。重复事件按账号和 event_id 去重，不按消息 seq 跨会话去重。

事件类型：

- `message.created`、`message.recalled`、`message.deleted`：刷新指定 conversation_id/seq。
- `receipt.changed`：刷新指定会话成员的累计回执。
- `conversation.changed`：刷新会话设置/清空边界/新会话。
- `group.changed`：刷新会话元数据和成员分页；若无权访问则移除授权视图。
- `group.requested`、`group.application.changed`：刷新入群申请列表。
- `friend.requested`、`friend.changed`、`block.changed`：刷新本人关系数据。
- `profile.changed`：刷新相关成员/好友展示资料。
- `device.changed`：刷新设备列表；撤销或轮换导致旧连接失效。

事件消费确认保存在客户端本地：应用完事件后再推进本设备游标。没有独立 `event.ack` API；事件保留不会因为某设备消费而提前删除。设备送达回执针对消息，不能拿事件游标代替会话消息 seq。

## 断线与恢复

1. 记录已处理的最后一个用户事件 ID。
2. 重连，在 auth 首帧传该游标；服务端先补持久化事件，后继续跟随。
3. 事件重复正常；重连过程中可能同时使用 HTTP `GET /v1/sync/events?after=...`。
4. 游标超出保留范围收到 `cursor_expired`（HTTP 410）。先获取 `/v1/sync/snapshot`，替换元数据、清空旧历史缓存，再加载授权历史和成员；之后从快照游标继续同步。
5. 访问令牌过期或撤销：连接关闭，HTTP 刷新或重新登录，再建立新连接。关闭前的错误帧可能来不及送达，不能依赖它作为唯一判断依据。

慢连接队列满时服务端关闭连接，不丢弃可靠事件后假装仍然同步成功。已提交事件仍在 MySQL。节点崩溃后客户端可以连任何健康实例。

## 心跳、限制和错误码

服务端每 20 秒发 WebSocket ping，客户端需回复 pong；60 秒无 pong 的连接被清理。客户端业务 `ping` op 只返回 pong 数据，不能替代协议层 pong。每连接入站帧最多 64 KiB，输出队列默认 128，单次写超时 5 秒；每用户每节点最多 16 个连接。退出时关闭连接并移除在线状态，异常退出靠 TTL 消失。

| 错误码 | 含义/处理 |
|---|---|
| unauthorized / auth_required | 登录、刷新或重新认证 |
| invalid_envelope / invalid_json / invalid_input | 修正格式、版本、长度和资源字段 |
| forbidden / blocked / muted | 当前没有业务权限，不应无条件重试 |
| not_found | 资源不存在或已不可访问 |
| idempotency_conflict | 原 ID 已用于不同内容；不要覆盖原消息 |
| list_changed | 会话排序变化，重新从第一页分页 |
| invalid_cursor / cursor_expired | 修正消息游标，或按快照流程恢复 |
| recall_expired | 超过撤回窗口 |
| rate_limited / connection_limit | 降低频率/连接数 |
| busy / rate_limit_unavailable | 等待依赖恢复，以相同 client_msg_id 重试 |
| internal | 记录 request_id 并排查；发送重试保留幂等 ID |

64 位整数客户端需使用支持精确整数的解码方式；JavaScript 客户端若未来 ID 超出安全整数范围，应采用保留大整数的 JSON 解析器。
