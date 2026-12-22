<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="api/chat/harbor-logo-dark.png">
    <img src="api/chat/harbor-logo.png" width="360" alt="Harbor IM">
  </picture>
</p>

<h1 align="center">Harbor IM</h1>

<p align="center"><a href="README.md">中文</a> · English</p>

<p align="center">An instant messaging system built with Go, gRPC, and Kafka, supporting reliable message delivery, multi-device synchronization, and web chat.</p>

<p align="center">
  <a href="https://github.com/lazymememe/harbor-im/actions/workflows/delivery.yml">
    <img src="https://github.com/lazymememe/harbor-im/actions/workflows/delivery.yml/badge.svg" alt="CI">
  </a>
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> ·
  <a href="#system-architecture">Architecture</a> ·
  <a href="#performance-benchmarks">Performance</a> ·
  <a href="#development-and-testing">Development &amp; Testing</a> ·
  <a href="#project-documentation">Documentation</a> ·
  <a href="#license">License</a>
</p>

Harbor IM uses separate gateways, a business service, and asynchronous workers. MySQL transactions keep messages, conversation sequence numbers, and events consistent. Kafka drives event notifications across gateways, and clients recover state after disconnections through a persistent event stream. The project includes a web chat interface, an HTTP API, and a WebSocket protocol, with optional AI-powered reply generation and draft refinement.

## Core Features

| Module | Features |
| --- | --- |
| Instant Messaging | Direct and group chats, text, images, files, audio recordings, quoted replies, message recall, @mentions, and message search |
| Conversations and Groups | Paginated conversations, pinning, mute settings, unread counts, group announcements, invitation approval, role management, and member muting |
| Multi-Device Synchronization | Conversation sequence numbers, per-user event cursors, reconnect catch-up, snapshot recovery for expired cursors, delivery receipts, and read receipts |
| Reliable Messaging | Idempotency via client message IDs, transactional outbox, asynchronous notifications, lease-based retries, and bounded task queues |
| Users and Permissions | Registration and login, token rotation and revocation, device management, friendships, blocklists, and resource access control |
| Connectivity and Security | WebSocket heartbeats and backpressure, Redis-backed rate limiting, mutual TLS 1.3 for gRPC, and private S3 attachments |
| Observability | Prometheus metrics, structured logging, request IDs, readiness checks, and auditing of sensitive operations |
| AI Assistant | Context-aware reply generation, draft refinement, three candidate suggestions, and support for OpenAI-compatible model APIs |

## Quick Start

### Requirements

- Docker Engine and Docker Compose
- Git and OpenSSL
- On Linux, `acl` (provides `setfacl`)
- Go 1.27 for local development and CLI examples

### Start the Services

```bash
git clone https://github.com/lazymememe/harbor-im.git
cd harbor-im

./scripts/init-env.sh
./scripts/init-certs.sh
docker compose up -d --build
```

The initialization scripts generate local credentials and development certificates for gRPC. The first build downloads Go dependencies and the source code for a pinned version of MinIO.

Once the services are running, open **[Web Chat](http://127.0.0.1:18080/chat)** to register an account and start chatting.

```bash
# Check gateway readiness
curl --fail http://127.0.0.1:18080/readyz
curl --fail http://127.0.0.1:18081/readyz

# Check service status
docker compose ps

# Run the end-to-end CLI demo
go run ./cmd/demo
```

| Service | Local Address |
| --- | --- |
| Web Chat / HTTP API | `http://127.0.0.1:18080`, `http://127.0.0.1:18081` |
| OpenAPI | [API Specification](api/openapi.json) · `/openapi.json` |
| WebSocket | `/v1/ws`, authentication in the first frame after connecting |
| gRPC Business Service | `127.0.0.1:18090` |
| Business / Worker Operational Endpoints | `127.0.0.1:19091` / `127.0.0.1:19090` |
| MySQL / Redis / Kafka | `13316` / `16389` / `19092` |
| MinIO API / Console | `19010` / `19011` |

Allowed origins, event retention periods, and worker concurrency can be configured in `.env`. See the [deployment guide](docs/deployment.md) for configuration options, TLS, backups, and troubleshooting. Use `docker compose down` to stop the services. Data volumes are preserved by default.

If the images have already been built, use `docker compose up -d --no-build`. See the [deployment guide](docs/deployment.md) and [Kafka/gRPC configuration](docs/kafka-grpc.md) for host-side builds, container packaging, and native Go debugging.

### Enable the AI Assistant (Optional)

Set `LLM_BASE_URL`, `LLM_API_KEY`, and `LLM_MODEL` in `.env`, then start the assistant service.

```bash
docker compose --profile assistant up -d --build
```

Use the reply or refinement feature in the chat input, select a suggestion, and continue editing before sending. See the [AI assistant documentation](docs/assistant.md) for supported model APIs, response formats, and configuration.

## System Architecture

```mermaid
flowchart LR
    Client[Web / CLI / API Client] -->|HTTP / WebSocket| Gateway[Gateway A / B]
    Gateway -->|gRPC mTLS| Business[Business Service]
    Gateway --> Redis[(Redis)]
    Gateway --> S3[(S3 / MinIO)]
    Business --> Redis
    Business --> MySQL[(MySQL)]
    Business -->|Committed Outbox tasks| Worker[Worker]
    Worker -->|Lease / Retry| MySQL
    Worker -->|Event notifications| Kafka[(Kafka)]
    Kafka -->|Independent consumer groups| Gateway
    Gateway -.->|HTTP| Assistant[AI Assistant]
```

| Component | Responsibilities |
| --- | --- |
| Gateway | HTTP/WebSocket access, connection management, rate limiting, attachment proxying, Kafka consumption, and event dispatch |
| Business | Real-time authorization, business transactions, message sequence allocation, history queries, and user event synchronization |
| Worker | Outbox publishing, notification tasks, failure retries, and periodic cleanup |
| MySQL | Persistent storage for messages, conversations, members, devices, user events, and outbox tasks |
| Kafka | Publishes event notifications keyed by user, with each gateway receiving them through an independent consumer group |
| Redis | Distributed rate limiting and online presence |
| S3 / MinIO | Private object storage for attachments |
| Assistant | Python/FastAPI service that generates reply and refinement suggestions through compatible model APIs |

### Message Flow

1. The Gateway receives a message command and calls the Business service over gRPC.
2. Within a MySQL transaction, Business checks permissions, handles the idempotency key, allocates a message sequence number, and writes the message, user events, and outbox tasks.
3. After the transaction commits successfully, the client receives a `server_received` ACK.
4. The Worker publishes an event notification to Kafka, prompting each gateway to wake the relevant connections.
5. The Gateway retrieves persistent events using the per-user event cursor and dispatches them over WebSocket. After reconnecting, clients resume from their last acknowledged cursor.

The message persistence ACK, device delivery, and user read receipts each have distinct semantics. See the [system architecture](docs/architecture.md), [messaging and synchronization semantics](docs/semantics.md), and [Kafka/gRPC message flow](docs/kafka-grpc.md) for details.

## Performance Benchmarks

The following figures come from historical benchmark reports in this repository, which include test resources, workload models, and reproduction instructions.

### End-to-End Latency for Cross-Gateway Direct Messages

The test used 5,000 active WebSocket connections, 2,500 cross-gateway chat pairs, and a rate of 200 messages per second for 60 seconds. Recipients fetched and verified message bodies over HTTP after receiving events, for a total of 12,000 messages.

| Metric | P95 | P99 |
| --- | ---: | ---: |
| Persistence ACK | 26.18 ms | 32.09 ms |
| Recipient receives event | 33.60 ms | 41.50 ms |
| Recipient retrieves message body | 37.32 ms | 46.29 ms |

[Full Benchmark Report](docs/evidence-p99-50ms-20261128/RESULTS.md) · [Load Testing Script](scripts/test-outbox-5000.sh)

### Batched Message Persistence in a 500-Member Group

The test used a single 500-member group, 200 text messages, and bursts of 8 concurrent messages. The MySQL instance was limited to 1 CPU and 512 MiB of memory. The following figures are the median of three runs after warm-up, covering the persistence path through the business service and MySQL.

| Metric | Individual Transactions | Batched Transactions |
| --- | ---: | ---: |
| Persistence throughput | 37.71 msg/s | 73.18 msg/s |
| ACK P95 | 222.65 ms | 151.61 ms |
| Transaction count | 200 | 25 |

[Batch Sending Benchmark Report](docs/evidence-send-batching-20261218/RESULTS.md)

## Development and Testing

```bash
make build          # Build services
make test           # Go unit tests and race detection
make vet            # Go static analysis
make integration    # Integration tests with real MySQL, Redis, MinIO, and other dependencies
make distributed    # Kafka / gRPC and dual-gateway tests
make assistant-test # AI assistant tests
make load           # HTTP load tests
```

Integration tests use a dedicated test database. See [CONTRIBUTING.md](CONTRIBUTING.md) for coding standards, tool installation, protocol generation, and data recovery tests.

```text
harbor-im/
├── api/              # OpenAPI, protobuf, and web chat interface
├── assistant/        # Python/FastAPI AI assistant
├── cmd/              # Service entry points, CLI examples, and load testing tools
├── internal/
│   ├── client/       # HTTP / WebSocket client
│   ├── im/           # Gateway, business service, messaging, and asynchronous tasks
│   └── protocol/     # Messaging protocol
├── migrations/       # MySQL migrations and checksums
├── pkg/rpcsecurity/  # gRPC mutual TLS configuration
├── scripts/          # Initialization, testing, and build scripts
├── deploy/           # Container build and reverse proxy configuration
└── docs/             # Design documents and performance benchmark reports
```

## Project Documentation

| Document | Contents |
| --- | --- |
| [Quick Learning Guide](docs/quickstart-learning.md) | From getting started to exploring the source code |
| [System Architecture](docs/architecture.md) | Service responsibilities, transactions, message ordering, and worker design |
| [Messaging and Synchronization Semantics](docs/semantics.md) | Conversations, permissions, receipts, and reconnection recovery rules |
| [WebSocket Protocol](docs/websocket.md) | Connections, authentication, events, heartbeats, and reconnection |
| [Kafka and gRPC](docs/kafka-grpc.md) | RPC, event notifications, mTLS, and failure recovery |
| [Deployment and Operations](docs/deployment.md) | Environment configuration, TLS, monitoring, backups, and troubleshooting |
| [AI Assistant](docs/assistant.md) | Model service configuration and APIs |
| [Contributing Guide](CONTRIBUTING.md) | Development standards and testing workflow |
| [Database Version Compatibility](docs/project-versions.md) | MySQL versions and migration of existing data |

Historical benchmark reports are located in `docs/evidence-*` and record experimental results for the source code versions tested at the time. Full raw run logs and temporary snapshots are generated locally by the test scripts.

## License

Harbor IM is licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE), with the SPDX identifier `LicenseRef-MITNC-1.0`. The license permits independent third parties to use, modify, distribute, and commercially exploit the project subject to its terms. It expressly excludes Anthropic and the affiliated parties, systems, and uses defined by the license, including model training, evaluation, and other use. The full license text governs the permissions and restrictions.

Third-party components are subject to their respective licenses.
