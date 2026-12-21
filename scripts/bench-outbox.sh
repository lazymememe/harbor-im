#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Reuse only a disposable, explicitly supplied database. Never start the full stack.
: "${OUTBOX_TEST_DSN:?set OUTBOX_TEST_DSN to a disposable harbor_outbox_test database}"
mode="${1:-poll}"
case "$mode" in
  poll | direct)
    export HARBOR_OUTBOX_BENCH=1 OUTBOX_BENCH_MODE="$mode"
    pattern='^TestOutboxPerformance$'
    ;;
  test)
    export HARBOR_OUTBOX_TEST=1
    pattern='^TestOutboxDirectIntegration$'
    ;;
  *)
    echo 'usage: bash scripts/bench-outbox.sh [poll|direct|test] [output-directory]' >&2
    exit 2
    ;;
esac
result_dir="${2:-/tmp/harbor-outbox-results}"
mkdir -p "$result_dir"
bench_binary="$PWD/output/.outbox-bench-scratch/outbox.test"
python3 scripts/guard-outbox-bench.py "$result_dir/build-$mode-resources.json" -- go test -p 1 -c -o "$bench_binary" ./internal/im
python3 scripts/guard-outbox-bench.py "$result_dir/$mode-resources.json" -- "$bench_binary" -test.run "$pattern" -test.v -test.timeout 100s | tee "$result_dir/$mode.txt"
