#!/usr/bin/env bash
# Source from repository root after scripts/init-env.sh.
set -a
# Generated at runtime by init-env.sh.
# shellcheck source=/dev/null
source .env
export MYSQL_DSN="harbor:${MYSQL_PASSWORD}@tcp(127.0.0.1:13316)/harbor?parseTime=true&loc=UTC&charset=utf8mb4&interpolateParams=true"
export KAFKA_BROKERS=127.0.0.1:19092
export KAFKA_TOPIC="${KAFKA_TOPIC:-harbor-im.events}"
export GRPC_BACKEND=127.0.0.1:18090
export KAFKA_GROUP_ID="${KAFKA_GROUP_ID:-local-api1}"
export REDIS_ADDR=127.0.0.1:16389
export S3_ENDPOINT=http://127.0.0.1:19010
export S3_BUCKET=harbor-im
set +a
