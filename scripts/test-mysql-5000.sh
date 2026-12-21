#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=/tmp/harbor-mysql-bench
project=harbor-mysql-bench
export MYSQL_BENCH_EVIDENCE_DIR="${MYSQL_BENCH_EVIDENCE_DIR:-$PWD/docs/evidence-mysql-retest}"
mkdir -p "$work" "$MYSQL_BENCH_EVIDENCE_DIR"
chmod 700 "$work"
python3 - << 'PY'
import secrets
import shlex
from pathlib import Path

root = Path("/tmp/harbor-mysql-bench")
f = root / "deps.env"
if not f.exists():
    f.write_text("MYSQL_BENCH_PASSWORD=" + secrets.token_hex(32) + "\n")
    f.chmod(0o600)
pw = f.read_text().strip().split("=", 1)[1]
f = root / "app.env"
if not f.exists():
    values = {
        "MYSQL_DSN": f"root:{pw}@tcp(127.0.0.1:23319)/harbor_mysql_bench?parseTime=true&loc=UTC&charset=utf8mb4&interpolateParams=true",
        "REDIS_ADDR": "127.0.0.1:26392",
        "REDIS_PASSWORD": "",
        "S3_ENDPOINT": "http://127.0.0.1:29012",
        "S3_ACCESS_KEY": "mysqlbench",
        "S3_SECRET_KEY": pw,
        "S3_BUCKET": "harbor-mysql-bench",
        "GRPC_SERVICE_TOKEN": secrets.token_hex(32),
        "KAFKA_BROKERS": "127.0.0.1:29093",
    }
    f.write_text("\n".join("export " + k + "=" + shlex.quote(v) for k, v in values.items()) + "\n")
    f.chmod(0o600)
PY
# Generated at runtime by this script.
# shellcheck source=/dev/null
source "$work/app.env"
# Upgrade cached fixtures as well as newly generated connection settings.
if [[ "$MYSQL_DSN" != *interpolateParams=* ]]; then
  export MYSQL_DSN="${MYSQL_DSN}&interpolateParams=true"
fi
REDIS_NAMESPACE="mysql-bench-$(date -u +%Y%m%dT%H%M%S)-$$"
export REDIS_NAMESPACE
export KAFKA_TOPIC="$REDIS_NAMESPACE"
export OUTBOX_CONCURRENCY=4 PUSH_CONCURRENCY=8
# Match the resource limits used in the new Raft log-replication run.
export GOMAXPROCS=2 GOMEMLIMIT=192MiB GOGC=50
export GOFLAGS=-p=1
export GOCACHE="${GOCACHE:-$PWD/.mysql-bench-build/cache}"
export GOTMPDIR="${GOTMPDIR:-$PWD/.mysql-bench-build/tmp}"
mkdir -p "$GOCACHE" "$GOTMPDIR"
docker compose --env-file "$work/deps.env" -f deploy/mysql-bench.compose.yaml -p "$project" up -d --wait
trap 'docker compose --env-file "$work/deps.env" -f deploy/mysql-bench.compose.yaml -p "$project" stop >/dev/null 2>&1' EXIT
go build -o "$work/harbor" ./cmd/harbor
go build -o "$work/mysqlbench" ./cmd/mysqlbench
"$work/harbor" -mode=migrate
"$work/harbor" -mode=init-storage
"$work/harbor" -mode=init-kafka
sha256sum go.mod go.sum internal/im/*.go cmd/harbor/*.go cmd/mysqlbench/*.go migrations/*.sql > "$MYSQL_BENCH_EVIDENCE_DIR/source-sha256.txt"
"$work/mysqlbench" > "$MYSQL_BENCH_EVIDENCE_DIR/load.jsonl" 2> "$MYSQL_BENCH_EVIDENCE_DIR/load.stderr"
cp "$work/business.log" "$work/worker.log" "$work/gateway1.log" "$work/gateway2.log" "$MYSQL_BENCH_EVIDENCE_DIR/"
python3 scripts/summarize-mysql-5000.py
