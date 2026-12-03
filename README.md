# Distributed SQL Query Engine with Worker Failure Recovery

Submit SQL, watch several worker processes execute it in parallel over NYC taxi data, and get **exactly the
same answer as PostgreSQL**, even when a worker crashes or comes back late with a duplicate result.

**Java 17 · Spring Boot 3 · Apache Calcite · PostgreSQL · Parquet · React · Docker Compose**

## The guarantee

> A partition may execute more than once, but its result contributes to the final answer exactly once.

Here is how the demo plays out on real data (from `scripts/bench.sh scenario late-worker`):

```
pausing worker-4 before commit for 10s
q-27/s1/p2: a1@worker-4=REJECTED {groups=237 trips=243779 revenue=4553341.22}
          | a2@worker-1=ACCEPTED {groups=237 trips=243779 revenue=4553341.22}
  -> both attempts produced output with IDENTICAL partial results; only attempt 2 was published
PASS result matches PostgreSQL exactly
```

Adding up every result the coordinator received would have counted $4,553,341.22 twice.

## How it works

```
 React dashboard ──SSE──┐
                        ▼
              ┌──────────────────┐   conditional UPDATEs   ┌────────────┐
  SQL ──────► │   Coordinator    │ ◄─────────────────────► │ PostgreSQL │ tasks, attempts, leases,
              │ Calcite → plan   │                         └────────────┘ accepted output refs
              │ tasks, leases,   │
              │ merge, ORDER/LIMIT│ ◄── claim / heartbeat / complete ──┐
              └──────────────────┘                                     │
                        │ reads ONLY accepted outputs          ┌───────┴───────┐
                        ▼                                      │  Worker 1..N  │ scan row group →
              shared storage: Parquet row groups (immutable)   │ (own JVMs)    │ filter → partial agg
                              work/q-42/s1/p7/a{attempt}/      └───────────────┘ → write own dir
```

1. **Validate and plan.** Calcite parses the SQL and checks names and types against the dataset manifest. `SqlPlanner`
   translates Calcite's relational tree into a worker pipeline and coordinator post-ops. Unsupported SQL gets
   a clear error, e.g. *"COUNT(DISTINCT ...) and other DISTINCT aggregates are not supported yet"*.
2. **Partition.** Each Parquet row group is one task. The dataset has 12, and workers *pull* tasks, so a faster
   worker takes more.
3. **Scan, filter, partially aggregate** on the worker. Only the needed columns are read. The worker sends back one
   row per group (about 240 rows per partition instead of about 250,000 trips).
4. **Merge** only the accepted partial of each partition. Money is a `DECIMAL` carried as exact `BigDecimal`
   (stored as integer cents in Parquet), so totals compare exactly.
5. **Rank globally.** `ORDER BY ... LIMIT 10` runs only after the merge. A zone that ranks 11th in every partition
   can still be 1st overall, so a per-worker LIMIT would be wrong. For plain row queries (no aggregation), a
   per-worker top-N *is* safe, and the planner pushes it down.

### Recovery rules (`coordinator/.../TaskService.java`)

| Rule | Implementation |
|---|---|
| Permanent task id | `q-42/s1/p7`; every claim increments `attempt` |
| Renewable lease | Heartbeats extend `lease_expires`. An expired lease is claimable as `attempt+1`, using `FOR UPDATE SKIP LOCKED` |
| Each attempt writes its own output | `work/q-42/s1/p7/a2/`, written to a temp directory then atomically renamed |
| One atomic publication | `UPDATE tasks SET state='COMMITTED', accepted_output=? WHERE task_id=? AND attempt=? AND owner=? AND state='RUNNING'` |
| Lost acknowledgment | Repeating an accepted completion returns `ALREADY_ACCEPTED` with no second count |
| Multi-stage | Partitioned-join stage-2 tasks are built from **accepted** stage-1 outputs only |

### Joins

| Strategy | When | What happens |
|---|---|---|
| Broadcast hash join | Smaller side ≤ `broadcast-threshold-bytes` (64 MB) | Each worker loads `zones` once per query into a hash map and probes its trip partition |
| Partitioned hash join | Otherwise, or forced | Stage 1 hash-partitions both sides into buckets. Stage 2 joins each bucket |

The strategy and the reason it was chosen appear in the dashboard and in `POST /api/explain`.

## Results (measured on this machine)

Hardware: macOS arm64, 8 cores, 16 GB, Java 17. Multi-process deployment on **one host**: the coordinator,
embedded PostgreSQL and the workers all share those 8 cores. Medians of 7 runs after 2 warm-up runs.

**Correctness** (`results/correctness.txt`): 13 of 13 suite queries match PostgreSQL exactly, on both
2,964,624 trips (Jan 2024) and 9,554,778 trips (Jan–Mar 2024). The suite covers NULL group keys, empty
filters (global and grouped), groups spread across every partition, HAVING, CASE, row top-N, broadcast and
partitioned joins, and duplicate join keys.

**Failure scenarios** (all verified against PostgreSQL):

| Scenario | Outcome |
|---|---|
| Worker crash | Killed worker-4 after it had published 1 partition. Its unfinished task was reassigned, its published partition stayed accepted, and the result matched |
| Late worker | Two attempts produced identical partials, the late one was rejected, and the result matched |
| Lost ack | Commit succeeded but the response was dropped. The worker retried, got `ALREADY_ACCEPTED`, and the partition was published once |

**Scaling** on the same query, 9,554,778 rows, 12 partitions (`results/scaling.csv`):

| Workers | Median | Speedup vs 1 worker |
|---|---|---|
| 1 | 1431 ms | 1.00× |
| 2 | 874 ms | 1.64× |
| 4 | 504 ms | 2.84× |

Why the speedup levels off: 12 partitions over 4 workers means 3 waves of tasks. Each task carries a fixed
cost of about 30 ms (claim plus commit HTTP round trips and two PostgreSQL transactions). The coordinator,
PostgreSQL and the workers compete for the same 8 cores. On the 3M-row dataset, where each task is only
about 50 ms of scanning, the speedup was just 1.69×, because coordination overhead is a bigger share of the work.

**Join strategies** (borough revenue, 9.5M trips, 265-row lookup table, `results/joins.csv`):

| Strategy | Median | Bytes moved | Peak worker heap |
|---|---|---|---|
| Broadcast | 651 ms | 6.8 KB | 238 MB |
| Partitioned | 1270 ms | 267.5 MB | 238 MB |

## Run it

### Without Docker (what was used for the results above)

```bash
python3 data/prepare_nyc_taxi.py --months 2024-01          # downloads TLC data, writes dataset + manifest
./mvnw package -DskipTests && (cd dashboard && npm install && npm run build)
scripts/run-local.sh 4                                     # coordinator (embedded PostgreSQL 16) + 4 worker JVMs
open http://localhost:8080
scripts/bench.sh load-reference --dataset data/datasets/nyc-yellow-2024-01
scripts/bench.sh correctness
scripts/bench.sh scenario late-worker    # also: crash, lost-ack
scripts/scaling.sh                       # 1/2/4 workers + join comparison
scripts/stop-local.sh
```

### With Docker Compose

```bash
docker compose up --build        # postgres + coordinator + worker-1..4, sharing ./data
docker compose pause worker-2    # real stop-the-world freeze; then: docker compose unpause worker-2
```

### Dashboard demo

1. Turn on **Demo pacing**, which holds each task for 2 s so there's time to click. This delay is not counted in task metrics.
2. Run the sample query, then click **Pause before commit** on a busy worker.
3. Watch the tile go orange (lease expired), another worker take over, then a red **rejected** bar appear on the
   paused worker's timeline lane. The story box shows both partial results and which one was published.

## Edge-case and skew data

```bash
python3 data/generate_synthetic.py --rows 3000000 --skew 0.6 --version synth-skew      # 60% of trips in one zone
python3 data/generate_synthetic.py --rows 2000000 --zones 500000 --version synth-bigdim  # large lookup table
scripts/run-local.sh 4 data/datasets/synth-skew && scripts/bench.sh joins
```

## Layout

| Path | Contents |
|---|---|
| `engine-core/` | Calcite planner, expression compiler, Parquet scanner, partition executor, partial-aggregate merge, `LocalEngine` (single-process, milestone 1) and its tests |
| `coordinator/` | Spring Boot: query API, task leases, atomic commits, stage transitions, merge, SSE, fault injection |
| `worker/` | Spring Boot: pull loop, heartbeats, chaos endpoints (`PAUSE_BEFORE_COMMIT`, `FREEZE`, `CRASH`, `PACE`) |
| `bench/` | Reference loader, correctness suite (`queries/suite.sql`), failure scenarios, scaling and join benchmarks |
| `dashboard/` | React + Vite UI |
| `data/` | Dataset preparation and synthetic generators |
| `scripts/` | Local multi-process launcher, benchmark helpers |
| `docker/`, `docker-compose.yml` | Container deployment |

Supported SQL: one table, or a two-table INNER equi-join; WHERE; GROUP BY with COUNT, SUM, MIN, MAX, AVG;
HAVING; ORDER BY; LIMIT/OFFSET; CASE, CAST, COALESCE, LIKE, and arithmetic.
Not yet supported: DISTINCT aggregates, outer joins, subqueries, window functions, and date types.
