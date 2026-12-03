package com.dsql.coordinator.service;

import com.dsql.coordinator.config.EngineProperties;
import com.dsql.coordinator.service.Protocol.*;
import com.dsql.core.exec.StagePlanner;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.TaskSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Task ownership and result publication. The correctness guarantee:
 *
 * <blockquote>A partition may execute more than once, but exactly one attempt's output is published,
 * and only published outputs are ever read downstream.</blockquote>
 *
 * Rules:
 * 1. Permanent task id (q-42/s1/p7); each claim increments {@code attempt}.
 * 2. Renewable lease; an expired lease makes the task claimable by another worker (attempt+1).
 * 3. Each attempt writes its own directory (.../a{attempt}); nothing is overwritten.
 * 4. Publication is one conditional UPDATE: it succeeds only if this attempt still owns the task and
 *    nothing has been published yet. Repeating an accepted completion returns the same answer.
 */
@Service
public class TaskService {
    private static final Logger log = LoggerFactory.getLogger(TaskService.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final EventBus events;
    private final EngineProperties props;
    private final FaultInjector faults;
    private final QueryService queries;

    public TaskService(JdbcTemplate jdbc, TransactionTemplate tx, EventBus events, EngineProperties props,
                       FaultInjector faults, QueryService queries) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.events = events;
        this.props = props;
        this.faults = faults;
        this.queries = queries;
    }

    // ------------------------------------------------------------------ claim

    public Optional<Assignment> claim(ClaimRequest req) {
        touchWorker(req.workerId(), req.url(), "IDLE", null, null, null);
        return tx.execute(status -> {
            // Retries of expired leases first (they hold the query up), then fresh work, oldest query first.
            List<Map<String, Object>> rows = jdbc.queryForList("""
                    SELECT t.task_id, t.query_id, t.stage, t.partition_no, t.kind, t.spec_json, t.state,
                           t.attempt, t.owner
                    FROM tasks t JOIN queries q ON q.query_id = t.query_id
                    WHERE q.state = 'RUNNING' AND t.stage = q.current_stage
                      AND (t.state = 'PENDING' OR (t.state = 'RUNNING' AND t.lease_expires < clock_timestamp()))
                    ORDER BY t.query_id, CASE WHEN t.state = 'RUNNING' THEN 0 ELSE 1 END, t.partition_no
                    LIMIT 1
                    FOR UPDATE OF t SKIP LOCKED
                    """);
            if (rows.isEmpty()) return Optional.<Assignment>empty();
            Map<String, Object> r = rows.get(0);
            String taskId = (String) r.get("task_id");
            long queryId = ((Number) r.get("query_id")).longValue();
            int prevAttempt = ((Number) r.get("attempt")).intValue();
            String prevOwner = (String) r.get("owner");
            boolean takeover = "RUNNING".equals(r.get("state"));
            int attempt = prevAttempt + 1;

            jdbc.update("""
                    UPDATE tasks SET attempt = ?, owner = ?, state = 'RUNNING',
                           lease_expires = clock_timestamp() + (? * interval '1 millisecond')
                    WHERE task_id = ?
                    """, attempt, req.workerId(), props.leaseMs(), taskId);
            String outputRef = taskId + "/a" + attempt;
            jdbc.update("INSERT INTO task_attempts(task_id, attempt, worker_id, status, output_ref) VALUES (?,?,?,'RUNNING',?)",
                    taskId, attempt, req.workerId(), outputRef);
            if (takeover) {
                jdbc.update("UPDATE task_attempts SET status = 'LEASE_EXPIRED' WHERE task_id = ? AND attempt = ? AND status = 'RUNNING'",
                        taskId, prevAttempt);
                events.publish(queryId, "RETRY", taskId, attempt, req.workerId(),
                        req.workerId() + " took over " + taskId + " from " + prevOwner
                                + " (attempt " + prevAttempt + " lease expired) as attempt " + attempt);
            } else {
                events.publish(queryId, "CLAIMED", taskId, attempt, req.workerId(),
                        req.workerId() + " claimed " + taskId + " attempt " + attempt);
            }
            String planJson = jdbc.queryForObject("SELECT plan_json FROM queries WHERE query_id = ?", String.class, queryId);
            return Optional.of(new Assignment(taskId, queryId, ((Number) r.get("stage")).intValue(),
                    ((Number) r.get("partition_no")).intValue(), attempt, (String) r.get("kind"),
                    (String) r.get("spec_json"), planJson, outputRef, props.leaseMs()));
        });
    }

    // ------------------------------------------------------------------ heartbeat

    public HeartbeatResponse heartbeat(HeartbeatRequest req) {
        touchWorker(req.workerId(), req.url(), req.state(), req.taskId(), req.attempt(), req.chaos());
        if (req.taskId() == null) return new HeartbeatResponse(true);
        int n = jdbc.update("""
                UPDATE tasks SET lease_expires = clock_timestamp() + (? * interval '1 millisecond')
                WHERE task_id = ? AND attempt = ? AND owner = ? AND state = 'RUNNING'
                """, props.leaseMs(), req.taskId(), req.attempt(), req.workerId());
        return new HeartbeatResponse(n == 1);
    }

    private void touchWorker(String id, String url, String state, String task, Integer attempt, String chaos) {
        jdbc.update("""
                INSERT INTO workers(worker_id, url, state, current_task, current_attempt, chaos, last_heartbeat)
                VALUES (?,?,?,?,?,?, clock_timestamp())
                ON CONFLICT (worker_id) DO UPDATE SET url = EXCLUDED.url, state = EXCLUDED.state,
                    current_task = EXCLUDED.current_task, current_attempt = EXCLUDED.current_attempt,
                    chaos = EXCLUDED.chaos, last_heartbeat = EXCLUDED.last_heartbeat
                """, id, url, state, task, attempt, chaos);
    }

    // ------------------------------------------------------------------ complete (atomic publication)

    public CompleteResponse complete(CompleteRequest req) {
        String metrics = Json.write(req.metrics());
        String summary = req.metrics() == null ? null : req.metrics().summary;
        boolean[] stageDone = {false};
        long[] qid = {0};
        CompleteResponse resp = tx.execute(status -> {
            Long queryId = jdbc.query("SELECT query_id FROM tasks WHERE task_id = ?",
                    rs -> rs.next() ? rs.getLong(1) : null, req.taskId());
            if (queryId == null) return new CompleteResponse(Outcome.REJECTED, "unknown task", null);
            qid[0] = queryId;
            // Serialize completions per query so stage transitions happen exactly once.
            jdbc.queryForList("SELECT 1 FROM queries WHERE query_id = ? FOR UPDATE", queryId);

            // THE conditional update: only the current owner's attempt, only if nothing is published yet.
            int won = jdbc.update("""
                    UPDATE tasks SET state = 'COMMITTED', accepted_attempt = attempt, accepted_output = ?,
                           accepted_worker = owner, committed_at = clock_timestamp()
                    WHERE task_id = ? AND attempt = ? AND owner = ? AND state = 'RUNNING'
                    """, req.outputRef(), req.taskId(), req.attempt(), req.workerId());

            if (won == 1) {
                jdbc.update("""
                        UPDATE task_attempts SET status = 'ACCEPTED', finished_at = clock_timestamp(), metrics_json = ?,
                               summary = ?, reason = NULL WHERE task_id = ? AND attempt = ?
                        """, metrics, summary, req.taskId(), req.attempt());
                events.publish(queryId, "COMMITTED", req.taskId(), req.attempt(), req.workerId(),
                        "accepted attempt " + req.attempt() + " of " + req.taskId() + " from " + req.workerId()
                                + (summary == null ? "" : " [" + summary + "]"));
                stageDone[0] = advanceIfStageComplete(queryId);
                return new CompleteResponse(Outcome.ACCEPTED, null, req.attempt());
            }

            Map<String, Object> t = jdbc.queryForMap(
                    "SELECT state, attempt, owner, accepted_attempt, accepted_worker FROM tasks WHERE task_id = ?", req.taskId());
            Integer accepted = (Integer) t.get("accepted_attempt");
            if (accepted != null && accepted == req.attempt() && req.workerId().equals(t.get("accepted_worker"))) {
                events.publish(queryId, "DUPLICATE_ACK", req.taskId(), req.attempt(), req.workerId(),
                        "repeated completion of already-accepted attempt " + req.attempt() + " - returned the existing outcome, nothing double-counted");
                return new CompleteResponse(Outcome.ALREADY_ACCEPTED, "this attempt was already accepted", accepted);
            }
            String reason = accepted != null
                    ? "partition already published by attempt " + accepted + " (" + t.get("accepted_worker") + ")"
                    : "lease lost: task now owned by attempt " + t.get("attempt") + " (" + t.get("owner") + ")";
            jdbc.update("""
                    UPDATE task_attempts SET status = 'REJECTED', finished_at = clock_timestamp(), metrics_json = ?,
                           summary = ?, reason = ? WHERE task_id = ? AND attempt = ?
                    """, metrics, summary, reason, req.taskId(), req.attempt());
            events.publish(queryId, "REJECTED", req.taskId(), req.attempt(), req.workerId(),
                    "late result from " + req.workerId() + " attempt " + req.attempt() + " rejected: " + reason
                            + (summary == null ? "" : " [" + summary + "]"));
            return new CompleteResponse(Outcome.REJECTED, reason, accepted);
        });

        if (stageDone[0]) queries.mergeAsync(qid[0]);
        if (resp.outcome() == Outcome.ACCEPTED && faults.shouldDropAck()) {
            events.publish(qid[0], "ACK_DROPPED", req.taskId(), req.attempt(), req.workerId(),
                    "fault injection: committed " + req.taskId() + " attempt " + req.attempt() + " but dropped the HTTP response");
            throw new FaultInjector.AckDroppedException();
        }
        return resp;
    }

    /**
     * Called inside the commit transaction with the query row locked. Creates the next stage's tasks
     * (from ACCEPTED outputs only) or marks the query ready to merge. Returns true if a merge should start.
     */
    private boolean advanceIfStageComplete(long queryId) {
        Map<String, Object> q = jdbc.queryForMap("SELECT state, stage_count, current_stage, plan_json FROM queries WHERE query_id = ?", queryId);
        if (!"RUNNING".equals(q.get("state"))) return false;
        int stage = ((Number) q.get("current_stage")).intValue();
        int stages = ((Number) q.get("stage_count")).intValue();
        Integer open = jdbc.queryForObject(
                "SELECT count(*) FROM tasks WHERE query_id = ? AND stage = ? AND state <> 'COMMITTED'", Integer.class, queryId, stage);
        if (open != null && open > 0) return false;

        if (stage < stages) {
            QueryPlan plan = Json.read((String) q.get("plan_json"), QueryPlan.class);
            List<TaskSpec> specs = new ArrayList<>();
            List<String> outputs = new ArrayList<>();
            jdbc.query("SELECT spec_json, accepted_output FROM tasks WHERE query_id = ? AND stage = ? ORDER BY partition_no",
                    rs -> {
                        specs.add(Json.read(rs.getString(1), TaskSpec.class));
                        outputs.add(rs.getString(2));
                    }, queryId, stage);
            List<TaskSpec> next = StagePlanner.joinStage(plan, specs, outputs);
            queries.insertTasks(queryId, stage + 1, next);
            jdbc.update("UPDATE queries SET current_stage = ? WHERE query_id = ?", stage + 1, queryId);
            events.publish(queryId, "STAGE_DONE", null, null, null,
                    "stage " + stage + " (shuffle) complete: " + specs.size() + " accepted outputs -> " + next.size() + " join tasks");
            return false;
        }
        jdbc.update("UPDATE queries SET state = 'MERGING', merge_started_at = clock_timestamp() WHERE query_id = ?", queryId);
        events.publish(queryId, "STAGE_DONE", null, null, null, "all partitions published; merging accepted results");
        return true;
    }

    // ------------------------------------------------------------------ fail

    public void fail(FailRequest req) {
        tx.executeWithoutResult(status -> {
            Map<String, Object> t = jdbc.queryForMap("SELECT query_id, attempt, owner, state FROM tasks WHERE task_id = ? FOR UPDATE", req.taskId());
            long queryId = ((Number) t.get("query_id")).longValue();
            jdbc.update("UPDATE task_attempts SET status = 'FAILED', finished_at = clock_timestamp(), reason = ? WHERE task_id = ? AND attempt = ?",
                    req.error(), req.taskId(), req.attempt());
            events.publish(queryId, "FAILED_ATTEMPT", req.taskId(), req.attempt(), req.workerId(), req.error());
            boolean current = ((Number) t.get("attempt")).intValue() == req.attempt()
                    && req.workerId().equals(t.get("owner")) && "RUNNING".equals(t.get("state"));
            if (!current) return;
            if (req.attempt() >= props.maxAttempts()) {
                jdbc.update("UPDATE queries SET state = 'FAILED', error = ?, finished_at = clock_timestamp() WHERE query_id = ? AND state = 'RUNNING'",
                        "task " + req.taskId() + " failed " + req.attempt() + " times: " + req.error(), queryId);
                events.publish(queryId, "QUERY_FAILED", req.taskId(), req.attempt(), null, req.error());
            } else {
                jdbc.update("UPDATE tasks SET state = 'PENDING', lease_expires = NULL WHERE task_id = ?", req.taskId());
            }
        });
    }

    // ------------------------------------------------------------------ lease monitor

    /** Surfaces expired leases on the timeline. Takeover itself happens lazily in {@link #claim}. */
    @Scheduled(fixedDelay = 500)
    public void reportExpiredLeases() {
        try {
            List<Map<String, Object>> expired = jdbc.queryForList("""
                    UPDATE task_attempts a SET status = 'LEASE_EXPIRED'
                    FROM tasks t
                    WHERE a.task_id = t.task_id AND a.attempt = t.attempt AND a.status = 'RUNNING'
                      AND t.state = 'RUNNING' AND t.lease_expires < clock_timestamp()
                    RETURNING a.task_id, a.attempt, a.worker_id, t.query_id
                    """);
            for (Map<String, Object> e : expired) {
                events.publish(((Number) e.get("query_id")).longValue(), "LEASE_EXPIRED", (String) e.get("task_id"),
                        (Integer) e.get("attempt"), (String) e.get("worker_id"),
                        "no heartbeat from " + e.get("worker_id") + " - " + e.get("task_id") + " attempt "
                                + e.get("attempt") + " may be reassigned");
            }
        } catch (Exception e) {
            log.debug("lease monitor: {}", e.getMessage());
        }
    }
}
