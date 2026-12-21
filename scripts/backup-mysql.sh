#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
output="${1:?usage: scripts/backup-mysql.sh path/to/new-backup.sql}"
[[ ! -e "$output" ]] || {
  echo 'Refusing to overwrite existing backup'
  exit 1
}
umask 077
partial="${output}.partial"
trap 'rm -f "$partial"' EXIT
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysqldump --single-transaction --set-gtid-purged=OFF --no-tablespaces -u harbor harbor' > "$partial"
mv "$partial" "$output"
echo 'MySQL backup completed; object storage must be backed up separately.'
