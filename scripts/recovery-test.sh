#!/usr/bin/env bash
# Prove that the database can be brought back in two ways:
#   1. restore a backup, then replay Kafka for what the backup missed;
#   2. rebuild everything from Kafka alone.
# Both use separate databases. The live one is only read.
set -euo pipefail
cd "$(dirname "$0")/.."

sql() { docker compose exec -T postgres psql -U paystorm -d "$1" -v ON_ERROR_STOP=1 -Atc "$2"; }

# One line that changes if any row changes. Times are left out, because a
# rebuild saves at a different moment and may pick another copy of a repeat.
fingerprint() {
    sql "$1" "SELECT
        (SELECT count(*) || ' payments, ' || coalesce(sum(hashtextextended(concat_ws('|', run_id, transaction_id,
            account_id, merchant_id, currency, amount_minor, payload_hash, rule_version, decision, reasons), 0)::numeric), 0) FROM transactions)
        || ' / ' ||
        (SELECT count(*) || ' conflicts, ' || coalesce(sum(hashtextextended(concat_ws('|', kafka_partition, kafka_offset, transaction_id), 0)::numeric), 0) FROM conflicts)
        || ' / ' ||
        (SELECT count(*) || ' quarantined, ' || coalesce(sum(hashtextextended(concat_ws('|', source_topic, source_partition, source_offset), 0)::numeric), 0) FROM quarantine)"
}
same() {
    if [ "$2" != "$3" ]; then
        printf 'FAILED: %s\n  live: %s\n  copy: %s\n' "$1" "$2" "$3"
        exit 1
    fi
    printf 'ok  %s\n    %s\n' "$1" "$3"
}
replay() {
    docker compose run --rm --no-deps -T \
        -e REBUILD_DATABASE_URL="postgres://paystorm:paystorm@postgres:5432/$1" rebuild > /dev/null
}
cleanup() {
    docker compose start writer > /dev/null 2>&1 || true
    for db in paystorm_restore paystorm_rebuild; do
        docker compose exec -T postgres dropdb -U paystorm --if-exists --force "$db" > /dev/null 2>&1 || true
    done
}
file=
trap 'cleanup; [ -z "$file" ] || rm -f "$file"' EXIT
cleanup

# Pause saving, so that the live database cannot change between the backup and
# the comparison. The API and screener keep working, and Kafka holds the rest.
docker compose stop writer > /dev/null 2>&1
before=$(fingerprint paystorm)
file=$(scripts/backup.sh)
docker compose exec -T postgres createdb -U paystorm paystorm_restore
docker compose exec -T postgres pg_restore -U paystorm -d paystorm_restore --exit-on-error < "$file"
same "The restored backup matches ($file)" "$before" "$(fingerprint paystorm_restore)"

# Now a payment that the backup has never seen.
docker compose start writer > /dev/null 2>&1
docker compose run --rm --no-deps -T demo > /dev/null
live=$(fingerprint paystorm)
if [ "$live" = "$(fingerprint paystorm_restore)" ]; then
    echo "FAILED: the new payment did not change the live database"
    exit 1
fi
echo "ok  The backup is now out of date by one payment"
replay paystorm_restore
same "Backup plus Kafka replay matches" "$live" "$(fingerprint paystorm_restore)"

docker compose exec -T postgres createdb -U paystorm paystorm_rebuild
replay paystorm_rebuild
same "A rebuild from Kafka alone matches" "$live" "$(fingerprint paystorm_rebuild)"
echo "PASSED"
