#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p bin
export GOCACHE="${GOCACHE:-/tmp/harbor-go-cache}"
source_dir="${MINIO_SOURCE:-/tmp/harbor-minio-source}"
commit=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
if [[ ! -d "$source_dir/.git" ]]; then
  git clone --depth 1 --branch RELEASE.2025-10-15T17-29-55Z https://github.com/minio/minio.git "$source_dir"
fi
[[ "$(git -C "$source_dir" rev-parse HEAD)" == "$commit" ]] || {
  echo 'Unexpected MinIO source revision'
  exit 1
}
project_root="$PWD"
(cd "$source_dir" && CGO_ENABLED=0 go build -buildvcs=false -trimpath -o "$project_root/bin/minio" .)
CGO_ENABLED=0 go build -buildvcs=false -trimpath -o bin/harbor ./cmd/harbor
cp /etc/ssl/certs/ca-certificates.crt bin/ca-certificates.crt
docker build -f deploy/Dockerfile.local --build-arg BINARY=harbor -t harbor-im:local .
docker build -f deploy/Dockerfile.local --build-arg BINARY=minio -t harbor-minio:source-20251015 .
