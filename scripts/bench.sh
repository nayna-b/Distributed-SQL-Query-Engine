#!/usr/bin/env bash
# Runs the benchmark harness: scripts/bench.sh correctness | scenario late-worker | scaling --label x ...
cd "$(dirname "$0")/.."
exec java -jar bench/target/bench-0.1.0.jar "$@"
