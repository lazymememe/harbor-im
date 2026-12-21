#!/usr/bin/env bash
# Real MySQL/Redis/S3/Kafka regression and race checks in a disposable stack.
set -euo pipefail
cd "$(dirname "$0")/.."
work="${MYSQL_SAFETY_WORK_DIR:-$PWD/output/.message-read-safety}"
evidence="${MYSQL_SAFETY_EVIDENCE_DIR:-$PWD/docs/evidence-message-read-safety}"
project="${MYSQL_SAFETY_PROJECT:-harbor-message-read-safety}"
mkdir -p "$work" "$evidence"
chmod 700 "$work"
export MYSQL_SAFETY_WORK_DIR="$work"
python3 - << 'PY'
import os
import secrets
import shlex
from pathlib import Path

root = Path(os.environ["MYSQL_SAFETY_WORK_DIR"]).resolve()
if not (root / "app.env").exists():
    password = secrets.token_hex(32)
    values = {
        "MYSQL_DSN": f"root:{password}@tcp(127.0.0.1:23319)/harbor_test?parseTime=true&loc=UTC&charset=utf8mb4&interpolateParams=true",
        "REDIS_ADDR": "127.0.0.1:26392",
        "REDIS_PASSWORD": "",
        "S3_ENDPOINT": "http://127.0.0.1:29012",
        "S3_ACCESS_KEY": "mysqlbench",
        "S3_SECRET_KEY": password,
        "S3_BUCKET": "harbor-test",
        "GRPC_SERVICE_TOKEN": secrets.token_hex(32),
        "KAFKA_BROKERS": "127.0.0.1:29093",
        "HARBOR_KAFKA_BROKERS": "127.0.0.1:29093",
    }
    (root / "app.env").write_text(
        "\n".join("export " + key + "=" + shlex.quote(value) for key, value in values.items())
        + "\n"
    )
    (root / "deps.env").write_text("MYSQL_BENCH_PASSWORD=" + password + "\n")
    (root / "app.env").chmod(0o600)
    (root / "deps.env").chmod(0o600)
PY
# Generated at runtime by this script.
# shellcheck source=/dev/null
source "$work/app.env"
export HARBOR_INTEGRATION=1 HARBOR_DISTRIBUTED=1 OUTBOX_WORKER_URL=
export GOMAXPROCS=2 GOMEMLIMIT=192MiB GOGC=50
export GOCACHE="${GOCACHE:-$PWD/output/.outbox-bench-scratch/go-cache}" GOTMPDIR="$work/go-tmp"
# Only the race build disables Redis inlining to bound compiler memory. The
# measured service build keeps its normal runtime optimizations.
BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/build-resources.json" -- go test -c -race -vet=off -ldflags=-w '-gcflags=github.com/redis/go-redis/v9=-c=1 -l' -p 1 -o "$work/im-race.test" ./internal/im
compose=(docker compose --env-file "$work/deps.env" -f deploy/mysql-bench.compose.yaml -f deploy/outbox-5000-limits.compose.yaml -p "$project")
cleanup() { "${compose[@]}" down -v --remove-orphans > "$evidence/cleanup.txt" 2>&1 || true; }
trap cleanup EXIT
"${compose[@]}" up -d --wait
# Credentials expand inside the container, not on the host.
# shellcheck disable=SC2016
"${compose[@]}" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h 127.0.0.1 -u root -e "CREATE DATABASE IF NOT EXISTS harbor_test CHARACTER SET utf8mb4"'
# Only this disposable database server gets a weak default, to verify that
# application connections explicitly retain safe snapshot semantics.
# Credentials expand inside the container, not on the host.
# shellcheck disable=SC2016
"${compose[@]}" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h 127.0.0.1 -u root -e "SET GLOBAL transaction_isolation='\''READ-UNCOMMITTED'\''"'
BENCH_MAX_RSS_MIB=1024 python3 scripts/guard-outbox-bench.py "$evidence/race-resources.json" -- "$work/im-race.test" -test.run '^Test' -test.v -test.timeout 150s > "$evidence/race.txt" 2>&1
