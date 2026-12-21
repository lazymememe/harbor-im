#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
./scripts/init-env.sh
docker compose up -d --wait kafka
export HARBOR_DISTRIBUTED=1
export HARBOR_KAFKA_BROKERS=127.0.0.1:19092
# Both suites use Kafka and gRPC. This target isolates failure scenarios
# against the same dedicated harbor_test fixture.
exec ./scripts/test-integration.sh -run '^TestIntegration/KafkaGRPC$' "$@"
