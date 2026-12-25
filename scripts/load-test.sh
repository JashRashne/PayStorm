#!/usr/bin/env bash
# Send payments at fixed rates, then let the checker look at every one of them.
#   STEPS="500:30s,1000:30s" scripts/load-test.sh
# The measurements are kept in data/runs/<run>.json.
set -euo pipefail
cd "$(dirname "$0")/.."

run=${RUN:-load-$(date +%s)}
mkdir -p data/runs
echo "run $run; watch it at http://localhost:3000"
# Check the payments even if the generator reports a problem.
result=0
docker compose run --rm --no-deps -T --use-aliases loadgen \
    -run "$run" -steps "${STEPS:-100:30s}" -max-waiting "${MAX_WAITING:-1000}" || result=$?
docker compose run --rm --no-deps -T checker -run "$run" -wait "${WAIT:-5m}"
exit "$result"
