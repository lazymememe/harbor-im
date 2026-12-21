#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode="${1:-direct}"
case "$mode" in direct | poll | group-hot | group-spread) ;; *)
  echo 'usage: bash scripts/test-outbox-5000.sh [direct|poll|group-hot|group-spread]' >&2
  exit 2
  ;;
esac
work="${MYSQL_BENCH_WORK_DIR:-$PWD/output/.outbox-5000}"
evidence="${MYSQL_BENCH_EVIDENCE_DIR:-$PWD/docs/evidence-outbox-5000-$(date +%Y%m%d-%H%M%S)}"
project="${MYSQL_BENCH_PROJECT:-harbor-outbox-5000}"
mkdir -p "$work" "$evidence"
chmod 700 "$work"
export MYSQL_BENCH_WORK_DIR="$work"
python3 - << 'PY'
import os
import secrets
import shlex
from pathlib import Path

root = Path(os.environ["MYSQL_BENCH_WORK_DIR"]).resolve()
if not (root / "app.env").exists():
    pw = secrets.token_hex(32)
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
    (root / "app.env").write_text(
        "\n".join("export " + k + "=" + shlex.quote(v) for k, v in values.items()) + "\n"
    )
    (root / "deps.env").write_text("MYSQL_BENCH_PASSWORD=" + pw + "\n")
    (root / "app.env").chmod(0o600)
    (root / "deps.env").chmod(0o600)
PY
# Generated at runtime by this script.
# shellcheck source=/dev/null
source "$work/app.env"
export MYSQL_BENCH_WORK_DIR="$work" MYSQL_BENCH_SERVER_BINARY="$work/harbor" MYSQL_BENCH_EVIDENCE_DIR="$evidence"
REDIS_NAMESPACE="outbox-5000-$(date -u +%Y%m%dT%H%M%S)-$$"
export REDIS_NAMESPACE KAFKA_TOPIC="outbox-5000-$$"
export OUTBOX_CONCURRENCY=4 PUSH_CONCURRENCY=8 OUTBOX_WORKER_URL=
export MYSQL_BENCH_OUTBOX_WORKER_URL=
if [[ "$mode" != poll ]]; then export MYSQL_BENCH_OUTBOX_WORKER_URL=http://127.0.0.1:39090/internal/outbox; fi
export GOMAXPROCS=2 GOMEMLIMIT=192MiB GOGC=50
# Cache and temporary files are on disk; /tmp may be tmpfs on this machine.
export GOCACHE="${GOCACHE:-$PWD/output/.outbox-bench-scratch/go-cache}" GOTMPDIR="$work/go-tmp"
# Reduce compiler parallelism for the large Redis package; preserve inlining
# and the resulting runtime optimizations used by the historical benchmark.
build_flags=(-p 1 -buildvcs=false '-gcflags=github.com/redis/go-redis/v9=-c=1')
BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/build-server-resources.json" -- go build "${build_flags[@]}" -o "$work/harbor" ./cmd/harbor
BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/build-client-resources.json" -- go build "${build_flags[@]}" -o "$work/mysqlbench" ./cmd/mysqlbench
compose=(docker compose --env-file "$work/deps.env" -f deploy/mysql-bench.compose.yaml -f deploy/outbox-5000-limits.compose.yaml -p "$project")
cleanup() { "${compose[@]}" down -v --remove-orphans > "$evidence/cleanup.txt" 2>&1 || true; }
trap cleanup EXIT
"${compose[@]}" up -d --wait
"$work/harbor" -mode=migrate
"$work/harbor" -mode=init-storage
"$work/harbor" -mode=init-kafka
sha256sum go.mod go.sum internal/im/*.go cmd/harbor/*.go cmd/mysqlbench/*.go migrations/*.sql > "$evidence/source-sha256.txt"
if [[ "$mode" == group-* ]]; then
  group_count=1
  if [[ "$mode" == group-spread ]]; then group_count=4; fi
  BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/load-resources.json" -- "$work/mysqlbench" -group-count "$group_count" | tee "$evidence/group.jsonl"
  exit 0
fi
status=0
seconds="${BENCH_SECONDS:-60}"
export MYSQL_BENCH_EXPECTED_MESSAGES="$((200 * seconds))"
# Five Go processes together may use up to 1 GiB RSS. The 1.5 GiB host floor
# remains in force; dependency containers also have separate hard memory caps.
BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/load-resources.json" -- "$work/mysqlbench" -seconds "$seconds" -warmup "${BENCH_WARMUP:-10}" -recovery "${BENCH_RECOVERY:-30}" > "$evidence/load.jsonl" 2> "$evidence/load.stderr" || status=$?
"${compose[@]}" logs --no-color --timestamps kafka > "$evidence/kafka.log" 2>&1 || true
kafka_id="$("${compose[@]}" ps -q kafka)"
if [[ -n "$kafka_id" ]]; then
  docker inspect --format '{{json .State.Health}}' "$kafka_id" > "$evidence/kafka-health.json"
  if [[ -n "${BENCH_KAFKA_JVM_OPTS:-}" ]]; then
    docker cp "$kafka_id:/tmp/harbor-kafka-gc-1.log" "$evidence/kafka-gc.log" 2> /dev/null || true
  fi
fi
for node in business worker gateway1 gateway2; do
  if [[ -f "$work/$node.log" ]]; then cp "$work/$node.log" "$evidence/$node.log"; fi
done
if [[ "$status" != 0 ]]; then exit "$status"; fi
python3 scripts/summarize-mysql-5000.py
if [[ -n "${BENCH_BODY_P99_MS:-}" ]]; then
  python3 scripts/check-message-latency.py "$evidence/summary.json" --p99-ms "$BENCH_BODY_P99_MS"
fi
