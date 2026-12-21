#!/usr/bin/env bash
# Check by default; --write applies the repository's source formatting.
set -euo pipefail
cd "$(dirname "$0")/.."
mode="${1:---check}"
case "$mode" in
  --check | --write) ;;
  *)
    echo 'usage: scripts/check-style.sh [--check|--write]' >&2
    exit 2
    ;;
esac
: "${GOIMPORTS:=goimports}"
: "${RUFF:=ruff}"
: "${SHFMT:=shfmt}"
: "${PRETTIER:=./node_modules/.bin/prettier}"
: "${PYTHON:=python3}"
export RUFF
for tool in "$GOIMPORTS" "$RUFF" "$SHFMT" "$PRETTIER" "$PYTHON"; do
  if ! command -v "$tool" > /dev/null 2>&1; then
    echo "Missing formatter: $tool. See CONTRIBUTING.md for setup." >&2
    exit 1
  fi
done
mapfile -t go_files < <(find cmd internal migrations api -name '*.go' ! -name '*.pb.go' -type f | sort)
if [[ "$mode" == --write ]]; then
  "$GOIMPORTS" -w -local harbor-im "${go_files[@]}"
  "$RUFF" check --fix assistant scripts
  "$RUFF" format assistant scripts
  "$PYTHON" scripts/format-python-heredocs.py scripts/*.sh
  "$SHFMT" -i 2 -ci -sr -w scripts/*.sh
  "$PRETTIER" --write api/assistant.html api/chat package.json package-lock.json .prettierrc.json compose.yaml deploy/*.yaml
else
  unformatted="$("$GOIMPORTS" -l -local harbor-im "${go_files[@]}")"
  if [[ -n "$unformatted" ]]; then
    printf 'Go files need formatting:\n%s\nRun make fmt.\n' "$unformatted" >&2
    exit 1
  fi
  "$RUFF" format --check assistant scripts
  "$PYTHON" scripts/format-python-heredocs.py --check scripts/*.sh
  "$SHFMT" -i 2 -ci -sr -d scripts/*.sh
  "$PRETTIER" --check api/assistant.html api/chat package.json package-lock.json .prettierrc.json compose.yaml deploy/*.yaml
fi
