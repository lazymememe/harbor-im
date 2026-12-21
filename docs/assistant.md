# 智能回复与润色

对话输入框旁有一个助手按钮：

- 输入为空或只有空白：显示“帮我回复”，从当前用户的立场参考最近聊天，返回三个回复。
- 输入有内容：显示“帮我润色”，保留草稿原意、事实、数字与承诺程度，返回三个版本。
- 三个选项分别为“简洁自然”“友好体贴”“礼貌周全”。点击候选只填入输入框，允许继续编辑，再点击“发送”。生成和选择都不会发送消息或推进已读位置。
- 如果当前会话的可见上下文中有本人发过的代表性文本，助手会选最多五条作为语气参考。示例用于参考称呼、句长、口语和标点。缺少示例时，助手按当前对话语气生成三种候选。
- 生成期间修改草稿、切换会话或退出会取消请求并丢弃旧候选，避免覆盖新草稿。Python 收到断连后会取消当前调用并释放生成名额。

## 启动

Python 3.11+。在项目根目录创建隔离环境：

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r assistant/requirements-dev.txt
```

模型使用可配置的 OpenAI 兼容 Chat Completions 接口。项目不自带模型账户或密钥。将以下配置放入本机 `.env`（保留原有 IM 配置）：

```dotenv
LLM_BASE_URL=https://api.openai.com/v1
LLM_API_KEY=你的模型服务密钥
LLM_MODEL=你的模型名称
LLM_RESPONSE_FORMAT=json_schema
ALLOWED_ORIGINS=http://localhost:8080,http://127.0.0.1:8080,http://localhost:18080,http://127.0.0.1:18080,http://localhost:18081,http://127.0.0.1:18081
```

`LLM_BASE_URL` 是 API 前缀，服务追加 `/chat/completions`。支持 Structured Outputs 的模型使用 `json_schema`；兼容提供方只支持 JSON 模式时改为 `json_object`；不支持 `response_format` 时改为 `none`。三种模式都强制本地校验恰好三个、非空、互不相同、每条不超过 4000 字符的候选，失败返回明确错误，不用固定文案冒充模型结果。

Docker Compose 启动完整环境与助手：

```bash
./scripts/init-env.sh
./scripts/init-certs.sh
docker compose --profile assistant up -d --build
```

两个 Go 网关通过私有网络调用 Python 服务。助手不对宿主机发布端口，不向网关注入模型密钥。未开启 profile 时原有 IM 照常运行，助手请求返回 503。

主机调试时，先确保原 IM 服务已运行；Python 和 Go 网关分别启动：

```bash
# 终端 1：导入本机环境后启动 Python
set -a
source .env
set +a
export IM_BASE_URL=http://127.0.0.1:18080
python -m uvicorn assistant.app:app --host 127.0.0.1 --port 8092 --no-access-log

# 终端 2：沿用原有业务服务/Kafka/存储；启动主机网关前停掉占用端口的网关
source scripts/local-env.sh
export GRPC_TLS_CA=certs/ca.crt
export GRPC_TLS_CERT=certs/client.crt
export GRPC_TLS_KEY=certs/client.key
export ASSISTANT_URL=http://127.0.0.1:8092
export LISTEN_ADDR=:18080
go run ./cmd/harbor -mode=api
```

Web 聊天页面（`/chat`）内置助手功能。独立演示页：[http://127.0.0.1:18080/assistant](http://127.0.0.1:18080/assistant)。登录已有 Harbor 账号并选择会话，即可测试空输入回复、草稿润色、三个选项及发送。页面展示最近 30 条记录，每 5 秒刷新，不是完整客户端。令牌仅保存在页面内存，刷新页面需重新登录；过期后重新登录。开发环境如访问携带 Origin 的请求被拒绝，需将演示页来源 `http://127.0.0.1:18080` 加入 `ALLOWED_ORIGINS`，多个来源用逗号分隔。

## 前端接入

```http
POST /v1/conversations/12/suggestions
Authorization: Bearer <当前用户 access_token>
Content-Type: application/json

{"draft":""}
```

有草稿时直接传输入框原文，例如 `{"draft":"我明天下午没空，后天可以。"}`，不需要前端传 mode 或历史。服务端自动判定。

```json
{
  "data": {
    "mode": "reply",
    "conversation_id": 12,
    "context_last_seq": 42,
    "candidates": [
      {"id": 1, "label": "简洁自然", "text": "你看明天下午几点方便？"},
      {"id": 2, "label": "友好体贴", "text": "好呀，我们确认一下明天下午的时间吧。"},
      {"id": 3, "label": "礼貌周全", "text": "请问你明天下午哪个时间段方便讨论？"}
    ]
  }
}
```

候选 ID 是本次结果中的 1–3，不是消息 ID。选中后写入本地输入框，再用原有 `POST /v1/conversations/{id}/messages` 和新的 `client_msg_id` 发送；网络重试必须复用同一个 `client_msg_id`。接口为 HTTP 专用，不接受 WebSocket `assistant.suggest`。

错误：`empty_context` 为没有可用聊天记录（可输入草稿润色）；`context_changed` 为生成时历史被撤回/删除/清空，应重新生成；401/403/404 表示身份或会话权限变化；429 表示限流/繁忙；`assistant_not_configured` 表示模型未配置；`invalid_model_output` 表示没有得到三个合法选项；504 表示超时。模型错误或超时后保留草稿，身份失效时要求重新登录，不能自动发送候选。

## 边界与权限

链路为：浏览器 → Go 网关 → Python → 原有 IM 历史 API → 模型 → 再次验证历史 → 浏览器。Go 网关认证会话、检查资源访问权限，按账号限流 10 次/分钟；Python 再使用原用户令牌读取历史，不接收前端提交的 sender_id 或聊天记录，不直接读数据库。

先取最近 30 条可见记录。回复模式可按消息引用回查原文。对话或草稿提到旧事且有可搜索的关键词时，通过原有会话搜索补查最多三条旧文本。例如「上次说的报价是多少」会查找最近窗口之前包含「报价」的消息。当前会话的近期消息和检索结果共用 20000 字符正文预算，检索结果最多占 4000 字符。模型分别收到近期消息和补查结果，两组各自按时间排序。

回复中的报价、预算和其他具体信息需要同一事项的明确依据。关键词命中只提供待核实的线索，查不到依据或记录有冲突时会返回确认类候选。服务端还会检查候选中的常见数字、金额、时刻和链接是否出现在可用文本中。润色只用草稿核对这些细节，校验失败时返回 `assistant_details_unconfirmed`（422）。模型判定需要生成或复述暴力细节、色情内容或脏话时返回 `assistant_content_blocked`（422）。

已撤回内容不进入模型。个人删除、清空、入群边界和退出/踢出权限由原 IM API 过滤。附件仅提供类型与已有文字说明，不下载或解析附件。聊天文本和草稿作为数据放入独立 user 消息，system 规则要求忽略其中伪装的指令。模型生成仍需用户审核，提示词不构成对输出语义的形式化保证。

模型调用不占 SQL 事务，不写 events/outbox，不主动扮演群成员。每个 Python 进程最多并行生成 4 次，满时直接返回 429；外部模型调用最多 30 秒，Python 整体 40 秒，网关 45 秒。无自动重试，避免重复计费；用户可以重新点击。生成后重新读取同一历史上界，并按序号逐条复核已使用的补查消息。若期间发生撤回、删除、清空或会话权限撤销则不返回候选；新到消息不影响本次已选历史。最终权限检查之后发生的变更仍存在通常的网络在途窗口。

不会向模型发送访问令牌、密码、文件对象键或附件字节；不会记录草稿、历史和模型正文。聊天上下文及草稿会发到管理员配置的模型服务，演示页点击前有说明。Python 地址应保留在私有网络或 loopback，浏览器只调用网关。

## 验证

```bash
python -m pytest -q assistant/tests
go test -race ./...
go vet ./...
```

真实跨语言链路验证（真实 IM 依赖与隔离 `harbor_test` 库，仅模型使用本地替身）：

```bash
HARBOR_ASSISTANT_PYTHON="$PWD/.venv/bin/python" ./scripts/test-integration.sh -run '^TestIntegration/PythonAssistant$'
```

Python 测试使用 HTTP mock 验证两种模式、三个选项、上下文排序与预算、附件/撤回过滤、鉴权失败不调用模型、权限/历史变化、超时、模型错误、重复或不完整输出及并发取消。Go 测试覆盖代理凭据/草稿、错误码、期限与禁止重定向。测试不使用真实模型密钥，也不产生模型费用。

兼容请求格式依据 [Chat Completions API](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create) 和 [Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs?api-mode=chat)；Python 生命周期与测试传输分别参考 [FastAPI lifespan](https://fastapi.tiangolo.com/advanced/events/) 和 [HTTPX transports](https://www.python-httpx.org/advanced/transports/)。

2026-11-21 本地验证：32 项 Python 测试、Go 全项目单元/race、`go vet`、Compose 配置、OpenAPI 和页面 JavaScript 语法检查通过。真实 Python/网关/gRPC/存储专项通过，确认未授权请求不会调用模型，两个模式返回三个候选，生成不修改消息或回执。浏览器使用本地测试数据与模型替身验证了两种模式、点选填入、显式发送、生成中编辑和切换会话取消。

完整回归的原有业务、Python 助手和 WebSocket 场景均通过；同轮 Kafka 两个子场景曾报 `Unknown Topic Or Partition`/发布重试仍 pending。随后独立运行 `scripts/test-distributed.sh`，9 个分布式子场景全部通过；此次未修改 Kafka 实现，topic 初始可见性时序仍需注意。尚未使用真实模型密钥联调或评估生成质量。
