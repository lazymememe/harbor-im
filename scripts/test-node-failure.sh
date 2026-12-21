#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Only the api2 service in this explicitly named harbor-im Compose project is killed.
trap 'docker compose start api2 >/dev/null' EXIT
GOCACHE="${GOCACHE:-/tmp/harbor-go-cache}" GOFLAGS=-buildvcs=false go run ./cmd/demo -kill-peer
