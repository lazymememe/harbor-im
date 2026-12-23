# 代码规范与检查

[English](CONTRIBUTING.md) · 中文

本项目使用 Go 1.27、Python 3.13 和 Bash。格式规则由工具执行，避免逐处约定排版。

## 本地准备

```bash
make tools
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r assistant/requirements-dev.txt
npm ci
```

将 `$(go env GOPATH)/bin` 加入 PATH。Node/npm 用于内置 Web 聊天和助手页面的开发格式检查，不是 Go 服务运行依赖。

```bash
make fmt              # 应用格式，包含脚本内嵌的 Python
make lint             # 格式、go vet、Staticcheck、Ruff、ShellCheck
make test             # Go 竞态测试
make assistant-test   # Python 助手测试，使用模拟上游
make test-tools       # 开发脚本回归测试
```

`make integration` 和 `make distributed` 需要专用测试数据库、Redis、Kafka 和对象存储，测试会清理指定测试库。不要连接业务数据库。工具路径可以通过 `GOIMPORTS`、`STATICCHECK`、`SHFMT`、`RUFF`、`SHELLCHECK`、`PRETTIER` 和 `PYTHON` 覆盖。

## Go

- 使用 goimports；导入按标准库、第三方包、`harbor-im` 本地包分组。
- 业务入口使用具名方法和操作专属 Command；`op + JSON` 只用于 RPC/WebSocket 协议解码，禁止恢复跨业务的万能参数结构体。
- HTTP 路由显式绑定具名 Handler。每个请求体使用自己的结构体；身份来自认证结果，路径 ID 来自路径。
- 认证、限流、超时和响应由公共层处理；业务权限和事务仍由 Service 校验。
- 多字段业务结构体按字段名初始化，避免依赖声明顺序；较长的配置、请求和响应分行书写。
- 同一类型使用一致的接收者名称：Gateway 用 `g`，Service 用 `s`，Tx 用 `t`。
- 返回错误而不是从资源持有函数中退出进程。用 `%w` 或 `errors.Join` 保留错误链，并检查关闭和超时结果。
- `Tx` 内部的 `fail`/`must` 是现有事务中止协议，由 `runTx` 统一处理 SQL 中止与回滚。批量发送在事务内部仅隔离单条请求只读校验阶段的 `Fault`，SQL 中止和其他 panic 仍须传播到 `runTx`；不能推广到 HTTP、CLI 等边界。
- 保留取消传播、幂等键和租约校验。外部网络操作不放进持有数据库锁的事务中。
- 错误日志不得包含密码、令牌、完整请求体或消息正文。

## Python、Shell 与页面

- Python 使用 Ruff 格式与静态检查；公开边界标注输入和返回类型。
- Shell 明确 Bash，使用 `set -euo pipefail`；被 source 的环境文件不擅自改变调用者的错误策略。
- 动态生成的 source 文件可使用局部 ShellCheck 注释，并说明原因；不全局关闭检查。
- Shell 中引用变量。声明和可能失败的命令替换分开，避免 export 掩盖错误。
- 内置助手 HTML/CSS/JavaScript、JSON 开发配置和部署 YAML 使用锁定版本的 Prettier；Python heredoc 也接受 Ruff 检查。

## 生成文件与历史材料

`api/rpc/*.pb.go` 和 `api/openapi.json` 由生成器维护，分别使用 `make proto`、`make openapi` 更新。已发布的 SQL 迁移有校验和，修正结构应增加迁移，不能重排旧文件。`docs/evidence*` 与 `output` 中的历史快照不参与格式化，保留其复现价值。

## 完整检查与恢复测试

`make check-migrations` 对比嵌入的 SQL 文件、按版本排序的清单和 `migrations/SHA256SUMS`。追加迁移时同步追加新文件的 SHA-256，保留旧版本的摘要。`make check-generated` 在临时目录重新生成并逐字节比较 OpenAPI 和两个 Go RPC 文件。使用 protoc 35.1、protoc-gen-go v1.36.12 和 protoc-gen-go-grpc v1.6.2，安装命令见 `.github/workflows/delivery.yml`。

```bash
make check-migrations check-generated lint
go test -race -count=1 -v ./...
make assistant-test test-tools build
make ci-dependencies
make recovery
```

真实依赖测试需要 Docker Engine、支持 `!override` 的 Compose，以及本机回环端口。首次运行可用 `docker build -f deploy/Dockerfile.minio -t harbor-minio:source-20251015 .` 准备仓库锁定的 MinIO 镜像。请在已安装助手依赖的 Python 环境中运行。两个目标都使用随机项目名、临时凭据、单独的数据卷和动态回环端口。依赖测试显式核对 Kafka/gRPC、Python 助手、清理、Outbox 和 Push 用例的 PASS 记录，缺失或跳过即失败。普通 Go race 命令会列出有环境门控的 SKIP。性能压测由专用脚本单独执行。

`make recovery` 在源端通过应用创建三个用户、私聊、文本和文件消息。客户端在发送前保存游标及会话，独立保存原始附件摘要。写入进程退出后执行 MySQL 逻辑备份和单节点 MinIO 停机卷归档。源卷释放后在另一项目的空卷中还原，使用新 Redis，通过原会话验证正文、文件引用与 SHA-256、非成员拒绝访问，以及分页补拉和追平后的空页。耗时从开始创建目标环境到所有断言通过，包含服务就绪等待。临时凭据、客户端状态和备份在演练结束时清理。

版本库包含 `.env.example`、源码、迁移及历史 Markdown 报告。运行日志、临时快照、IDE 配置、`output/`、本地环境文件和证书私钥由开发环境管理。使用以下命令检查索引与未跟踪的源码文件。

```bash
git ls-files -ci --exclude-standard
git ls-files --others --exclude-standard -- cmd internal migrations api scripts deploy
```
