#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
./scripts/init-env.sh
docker compose up -d --wait mysql redis minio kafka
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -u root -e "CREATE DATABASE IF NOT EXISTS harbor_test CHARACTER SET utf8mb4; GRANT ALL PRIVILEGES ON harbor_test.* TO '\''harbor'\''@'\''%'\'';"'
source scripts/local-env.sh
export MYSQL_DSN="harbor:${MYSQL_PASSWORD}@tcp(127.0.0.1:13316)/harbor_test?parseTime=true&loc=UTC&charset=utf8mb4&interpolateParams=true"
export HARBOR_INTEGRATION=1
GOCACHE="${GOCACHE:-/tmp/harbor-go-cache}" go test -race -count=1 -v ./internal/im "$@"
