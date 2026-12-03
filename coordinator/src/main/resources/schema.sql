-- Coordinator metadata. Every state transition that matters for correctness is a conditional UPDATE.

CREATE TABLE IF NOT EXISTS datasets (
    version          TEXT PRIMARY KEY,
    description      TEXT,
    manifest_sha256  TEXT NOT NULL,
    registered_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS queries (
    query_id         BIGSERIAL PRIMARY KEY,
    sql_text         TEXT NOT NULL,
    dataset_version  TEXT,
    state            TEXT NOT NULL,              -- RUNNING | MERGING | FINISHED | FAILED
    plan_json        TEXT,
    strategy         TEXT,                       -- SCAN | BROADCAST | PARTITIONED
    strategy_reason  TEXT,
    stage_count      INT NOT NULL DEFAULT 1,
    current_stage    INT NOT NULL DEFAULT 1,
    error            TEXT,
    options_json     TEXT,
    submitted_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    planning_ms      BIGINT,
    merge_started_at TIMESTAMPTZ,
    merge_ms         BIGINT,
    finished_at      TIMESTAMPTZ,
    result_json      TEXT
);

-- One row per logical unit of work (permanent id), e.g. q-42/s1/p7.
-- attempt/owner/lease describe the CURRENT attempt; accepted_* is the single published result.
CREATE TABLE IF NOT EXISTS tasks (
    task_id          TEXT PRIMARY KEY,
    query_id         BIGINT NOT NULL REFERENCES queries(query_id),
    stage            INT NOT NULL,
    partition_no     INT NOT NULL,
    kind             TEXT NOT NULL,
    spec_json        TEXT NOT NULL,
    state            TEXT NOT NULL,              -- PENDING | RUNNING | COMMITTED
    attempt          INT NOT NULL DEFAULT 0,
    owner            TEXT,
    lease_expires    TIMESTAMPTZ,
    accepted_attempt INT,
    accepted_output  TEXT,
    accepted_worker  TEXT,
    committed_at     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS tasks_by_query ON tasks(query_id, stage, partition_no);
CREATE INDEX IF NOT EXISTS tasks_claimable ON tasks(state, lease_expires);

-- Every attempt ever made, including the ones that lost the race (for the dashboard / breakdown).
CREATE TABLE IF NOT EXISTS task_attempts (
    task_id          TEXT NOT NULL,
    attempt          INT NOT NULL,
    worker_id        TEXT NOT NULL,
    status           TEXT NOT NULL,              -- RUNNING | LEASE_EXPIRED | ACCEPTED | REJECTED | FAILED
    output_ref       TEXT,
    reason           TEXT,
    summary          TEXT,
    metrics_json     TEXT,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at      TIMESTAMPTZ,
    PRIMARY KEY (task_id, attempt)
);

CREATE TABLE IF NOT EXISTS workers (
    worker_id        TEXT PRIMARY KEY,
    url              TEXT,
    state            TEXT,
    current_task     TEXT,
    current_attempt  INT,
    chaos            TEXT,
    last_heartbeat   TIMESTAMPTZ,
    first_seen       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS query_events (
    event_id         BIGSERIAL PRIMARY KEY,
    query_id         BIGINT,
    ts               TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    type             TEXT NOT NULL,
    task_id          TEXT,
    attempt          INT,
    worker_id        TEXT,
    message          TEXT
);
CREATE INDEX IF NOT EXISTS events_by_query ON query_events(query_id, event_id);
