#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Requires protoc and the protoc-gen-go / protoc-gen-go-grpc plugins on PATH.
protoc --go_out="${1:-.}" --go_opt=module=harbor-im --go-grpc_out="${1:-.}" --go-grpc_opt=module=harbor-im api/rpc/business.proto
