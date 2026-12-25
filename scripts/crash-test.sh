#!/usr/bin/env bash
# Crash every part of PayStorm while payments are flowing, then let the checker
# decide whether anything was lost, repeated, or changed. Takes about 75 seconds.
set -euo pipefail
cd "$(dirname "$0")/.."

run="crash-$(date +%s)"
steps=${STEPS:-150:60s}
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
start=$SECONDS
say() { printf '%3ds  %s\n' $((SECONDS - start)) "$*"; }

# Whatever happens, leave every service running.
trap 'docker compose start kafka postgres api screener writer > /dev/null 2>&1 || true' EXIT

sending() { kill -0 "$sender" 2> /dev/null; }
need_traffic() {
    if ! sending; then
        echo "INCONCLUSIVE: the traffic ended before every crash was done"
        exit 2
    fi
}
# SIGKILL gives the program no chance to clean up, like a power cut.
crash() {
    need_traffic
    say "kill $1"
    docker compose kill -s SIGKILL "$1" > /dev/null 2>&1
    sleep 1
    docker compose start "$1" > /dev/null 2>&1
    sleep "$2"
}
# Random kills can miss the riskiest moment. This one hits it every time: the
# batch is stored, but the position is not committed yet.
crash_before_commit() {
    need_traffic
    say "crash $1 after it stores a batch and before it commits"
    docker compose stop "$1" > /dev/null 2>&1
    sleep 1
    if docker compose run --rm --no-deps -T -e CRASH_BEFORE_COMMIT=1 "$1" > /dev/null 2>&1; then
        echo "INCONCLUSIVE: $1 did not crash"
        exit 2
    fi
    docker compose start "$1" > /dev/null 2>&1
    sleep 1
}

mkdir -p data/runs
say "send payments, $steps (run $run)"
# No comparison with the API's counters: they restart from 0 with each crash.
docker compose run --rm --no-deps -T --use-aliases -e PROMETHEUS_URL= loadgen \
    -run "$run" -steps "$steps" -repeat-every 20 -drain 90s > "data/runs/$run.log" 2>&1 &
sender=$!
sleep 4
need_traffic

crash screener 3
crash writer 3
crash api 3
crash_before_commit screener
crash_before_commit writer
crash postgres 4
crash kafka 6
crash api 0
need_traffic
say "every crash is done; waiting for the last payments"
wait "$sender" || { echo "INCONCLUSIVE: the sender failed"; tail -3 "data/runs/$run.log"; exit 2; }
command grep -E '^(sent|attempts) ' "data/runs/$run.log"

repeated=$(docker compose logs --no-log-prefix --since "$since" writer | command grep -c '"event_type":"writer.repeated"' || true)
say "batches where the writer skipped payments it had already saved: $repeated"
say "check"
docker compose run --rm --no-deps -T checker -run "$run"
