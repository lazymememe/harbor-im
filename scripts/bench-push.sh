#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Isolated containers and database; no production queues or application changes.
push_project="${PUSH_TEST_PROJECT:-harbor-push-batch-20261127}"
docker compose -p "$push_project" up -d --wait mysql redis minio kafka
docker compose -p "$push_project" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -u root -e "CREATE DATABASE IF NOT EXISTS harbor_push_test CHARACTER SET utf8mb4; GRANT ALL PRIVILEGES ON harbor_push_test.* TO '\''harbor'\''@'\''%'\''; CREATE DATABASE IF NOT EXISTS harbor_test CHARACTER SET utf8mb4; GRANT ALL PRIVILEGES ON harbor_test.* TO '\''harbor'\''@'\''%'\'';"'
source scripts/local-env.sh
export MYSQL_DSN="harbor:${MYSQL_PASSWORD}@tcp(127.0.0.1:13316)/harbor_push_test?parseTime=true&loc=UTC&charset=utf8mb4"
export HARBOR_PUSH_TEST=1
export HARBOR_PUSH_BENCH=1
export GOCACHE="${GOCACHE:-/tmp/harbor-go-cache}"
go test -count=1 -timeout=10m -run "${PUSH_TEST_PATTERN:-^TestPush(BatchIntegration|Performance)$}" -v ./internal/im
