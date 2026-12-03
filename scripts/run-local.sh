#!/usr/bin/env bash
# Multi-process deployment on one host, without Docker:
#   1 coordinator (with an embedded PostgreSQL 16 server) + N worker JVMs sharing data/work.
# Usage: scripts/run-local.sh [workers=4] [dataset=data/datasets/nyc-yellow-2024-01]
set -euo pipefail
cd "$(dirname "$0")/.."
WORKERS=${1:-4}
DATASET=${2:-data/datasets/nyc-yellow-2024-01}
PACING=${DEMO_PACING_MS:-0}
mkdir -p logs data/work
[ -f coordinator/target/coordinator-0.1.0.jar ] || ./mvnw -q package -DskipTests
"$(dirname "$0")/stop-local.sh" >/dev/null 2>&1 || true

echo "starting coordinator (dataset $DATASET) ..."
EMBEDDED_PG=true MANIFEST="$DATASET/manifest.json" WORK_ROOT=data/work STATIC_DIR="file:dashboard/dist/,classpath:/static/" \
  nohup java -Xmx2g -jar coordinator/target/coordinator-0.1.0.jar > logs/coordinator.log 2>&1 &
echo $! > logs/coordinator.pid
for i in $(seq 1 90); do
  curl -sf localhost:8080/actuator/health >/dev/null 2>&1 && break
  sleep 1
done
curl -sf localhost:8080/actuator/health >/dev/null || { echo "coordinator failed, see logs/coordinator.log"; exit 1; }

for i in $(seq 1 "$WORKERS"); do
  PORT=$((8080 + i))
  WORKER_ID="worker-$i" PORT=$PORT WORKER_URL="http://localhost:$PORT" COORDINATOR_URL=http://localhost:8080 \
  MANIFEST="$DATASET/manifest.json" WORK_ROOT=data/work DEMO_PACING_MS=$PACING \
    nohup java -Xmx1g -jar worker/target/worker-0.1.0.jar > "logs/worker-$i.log" 2>&1 &
  echo $! > "logs/worker-$i.pid"
done
for i in $(seq 1 60); do
  n=$(curl -s localhost:8080/api/workers | python3 -c "import sys,json; print(sum(1 for w in json.load(sys.stdin) if w['heartbeat_age_ms'] < 5000))" 2>/dev/null || echo 0)
  [ "$n" -ge "$WORKERS" ] && break
  sleep 1
done
echo "coordinator: http://localhost:8080   workers live: $n   (logs in logs/)"
echo "reference PostgreSQL: jdbc:postgresql://localhost:54329/reference (user postgres)"
