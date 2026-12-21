#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -e .env ]]; then
  if ! grep -qE '^GRPC_SERVICE_TOKEN=.{32,}$' .env; then
    umask 077
    printf 'GRPC_SERVICE_TOKEN=%s\n' "$(openssl rand -hex 32)" >> .env
    echo 'Added private gRPC service token to existing .env'
  fi
  exit 0
fi
umask 077
for key in MYSQL_ROOT_PASSWORD MYSQL_PASSWORD REDIS_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY GRPC_SERVICE_TOKEN; do printf '%s=%s\n' "$key" "$(openssl rand -hex 24)"; done > .env
printf '%s\n' 'ALLOWED_ORIGINS=http://localhost:8080,http://127.0.0.1:8080,http://localhost:18080,http://127.0.0.1:18080,http://localhost:18081,http://127.0.0.1:18081' >> .env
echo 'Generated local secrets in .env'
