#!/usr/bin/env bash
# Same dataset, same query, 1 / 2 / 4 workers; median of N runs each -> results/scaling.csv
set -euo pipefail
cd "$(dirname "$0")/.."
DATASET=${1:-data/datasets/nyc-yellow-2024-01}
RUNS=${RUNS:-7}
for n in 1 2 4; do
  scripts/run-local.sh "$n" "$DATASET" | tail -1
  sleep 2
  scripts/bench.sh scaling --label "workers=$n" --runs "$RUNS" --warmup 2 | tail -1
done
scripts/bench.sh joins --runs 5 | tail -2
