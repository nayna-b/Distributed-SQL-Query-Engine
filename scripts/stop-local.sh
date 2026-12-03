#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for f in logs/worker-*.pid logs/coordinator.pid; do
  [ -f "$f" ] || continue
  kill "$(cat "$f")" 2>/dev/null || true
  rm -f "$f"
done
sleep 2
echo stopped
