# Coding Standards and Checks

English · [中文](CONTRIBUTING.zh-CN.md)

This project uses Go 1.27, Python 3.13, and Bash. Formatting rules are enforced by tools to keep formatting consistent throughout the repository.

## Local Setup

```bash
make tools
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r assistant/requirements-dev.txt
npm ci
```

Add `$(go env GOPATH)/bin` to your PATH. Node.js and npm are used for development formatting checks on the built-in web chat and assistant pages. They are not runtime dependencies of the Go services.

```bash
make fmt              # Format code, including Python embedded in scripts
make lint             # Formatting, go vet, Staticcheck, Ruff, ShellCheck
make test             # Go tests with the race detector
make assistant-test   # Python assistant tests with a mocked upstream
make test-tools       # Regression tests for development scripts
```

`make integration` and `make distributed` require a dedicated test database, Redis, Kafka, and object storage. Tests clear the designated test database. Do not connect them to an application database. Tool paths can be overridden through `GOIMPORTS`, `STATICCHECK`, `SHFMT`, `RUFF`, `SHELLCHECK`, `PRETTIER`, and `PYTHON`.

## Go

- Use goimports. Group imports into the standard library, third-party packages, and local `harbor-im` packages.
- Use named methods and operation-specific Command types for business entry points. Reserve `op + JSON` for RPC and WebSocket protocol decoding. Avoid reintroducing a generic parameter struct shared across business operations.
- Bind HTTP routes explicitly to named handlers. Each request body has its own struct. Obtain identity from authentication results and path IDs from the URL path.
- Handle authentication, rate limiting, timeouts, and responses in the shared layer. Service remains responsible for business authorization and transactions.
- Initialize multi-field business structs with named fields to avoid depending on declaration order. Write longer configurations, requests, and responses across multiple lines.
- Use consistent receiver names for each type. Use `g` for Gateway, `s` for Service, and `t` for Tx.
- Return errors from functions that hold resources so callers can handle them without terminating the process. Preserve error chains using `%w` or `errors.Join`, and check close and timeout results.
- The `fail` and `must` methods inside `Tx` implement the existing transaction-abort protocol. `runTx` handles SQL aborts and rollbacks. Within a batch-send transaction, isolate only a single request's `Fault` during its read-only validation phase. SQL aborts and other panics must propagate to `runTx`. Keep this protocol confined to transactions and outside HTTP, CLI, and other boundaries.
- Preserve cancellation propagation, idempotency keys, and lease validation. Keep external network operations outside transactions that hold database locks.
- Error logs must never contain passwords, tokens, full request bodies, or message contents.

## Comments and Compatibility

- Use comments for constraints that are hard to infer from the code, such as lock ordering, transaction boundaries, idempotent retries, and fallback behavior. Place each comment where the code relies on the constraint. Clear names and routine control flow can stand on their own.
- When changing HTTP, WebSocket, or RPC behavior, check the affected entry points, protocol documentation, and existing clients. For messages, events, or background queues, verify retries, catch-up after reconnect, duplicate delivery, or lease expiry as applicable.
- When changing authorization or visibility, verify both allowed and denied paths. Use existing test entry points and add coverage for regressions the current cases would miss.

## Python, Shell, and Web Pages

- Use Ruff for Python formatting and static analysis. Annotate inputs and return types at public boundaries.
- Explicitly use Bash and `set -euo pipefail`. Environment files loaded with `source` must preserve the caller's error-handling policy.
- Dynamically generated source files may use local ShellCheck directives with an explanation. Keep checks enabled globally.
- Quote shell variables. Separate declarations from command substitutions that may fail so `export` cannot mask errors.
- Use the pinned Prettier version for the built-in assistant HTML, CSS, JavaScript, JSON development configuration, and deployment YAML. Ruff also checks Python heredocs.

## Generated Files and Historical Artifacts

`api/rpc/*.pb.go` and `api/openapi.json` are maintained by generators. Update them using `make proto` and `make openapi`, respectively. Released SQL migrations have checksums. Add a new migration to correct the schema and preserve the order of existing files. Historical snapshots in `docs/evidence*` and `output` are excluded from formatting to preserve reproducibility.

## Full Checks and Recovery Tests

`make check-migrations` compares the embedded SQL files, the version-ordered manifest, and `migrations/SHA256SUMS`. When appending a migration, append the new file's SHA-256 checksum and preserve the existing checksums. `make check-generated` regenerates OpenAPI and both Go RPC files in a temporary directory and compares them byte for byte. Use protoc 35.1, protoc-gen-go v1.36.12, and protoc-gen-go-grpc v1.6.2. See `.github/workflows/delivery.yml` for installation commands.

```bash
make check-migrations check-generated lint
go test -race -count=1 -v ./...
make assistant-test test-tools build
make ci-dependencies
make recovery
```

Tests against real dependencies require Docker Engine, a Compose version that supports `!override`, and local loopback ports. Before the first run, you can build the pinned MinIO image using `docker build -f deploy/Dockerfile.minio -t harbor-minio:source-20251015 .`. Run the tests in a Python environment with the assistant dependencies installed. Both targets use random project names, temporary credentials, separate data volumes, and dynamically assigned loopback ports. The dependency tests explicitly verify PASS records for Kafka/gRPC, the Python assistant, cleanup, Outbox, and Push cases. Missing or skipped cases cause failure. The regular Go race test command lists environment-gated cases as SKIP. Performance benchmarks run separately through dedicated scripts.

`make recovery` creates three users, a direct chat, a text message, and a file message through the application in the source environment. Before sending, clients save their cursors and sessions and independently retain the original attachment checksum. After the writing process exits, the test takes a logical MySQL backup and an offline volume archive of the single-node MinIO instance. Once the source volumes are released, the test restores data into empty volumes in another project and uses a fresh Redis instance. It verifies message contents, file references and SHA-256 checksums, access denial for non-members, paginated catch-up, and an empty page once synchronization is complete, all with the original sessions. Recovery time is measured from the start of target environment creation until every assertion passes, including the wait for services to become ready. Temporary credentials, client state, and backups are cleaned up after the exercise.

The repository contains `.env.example`, source code, migrations, and historical Markdown reports. Runtime logs, temporary snapshots, IDE configuration, `output/`, local environment files, and certificate private keys are managed by the development environment. Use these commands to check the index and untracked source files.

```bash
git ls-files -ci --exclude-standard
git ls-files --others --exclude-standard -- cmd internal migrations api scripts deploy
```
