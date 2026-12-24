#!/usr/bin/env bash
# Save a backup of PostgreSQL to data/backups. Safe while payments are flowing:
# pg_dump sees one consistent moment.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/backups
file="data/backups/paystorm-$(date -u +%Y%m%dT%H%M%SZ).dump"
# A backup that stops halfway must never look like a finished one.
trap 'rm -f "$file.partial"' EXIT
docker compose exec -T postgres pg_dump -U paystorm --format=custom paystorm > "$file.partial"
mv "$file.partial" "$file"
echo "$file"
