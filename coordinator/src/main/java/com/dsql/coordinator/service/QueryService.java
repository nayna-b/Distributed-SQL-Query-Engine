package com.dsql.coordinator.service;

import com.dsql.coordinator.config.EngineProperties;
import com.dsql.core.exec.QueryResult;
import com.dsql.core.exec.ResultMerger;
import com.dsql.core.exec.StagePlanner;
import com.dsql.core.exec.TaskMetrics;
import com.dsql.core.plan.JoinStrategy;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.SqlPlanner;
import com.dsql.core.plan.TaskSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class QueryService {
    private static final Logger log = LoggerFactory.getLogger(QueryService.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final CatalogService catalog;
    private final EventBus events;
    private final EngineProperties props;
    private final ExecutorService mergePool = Executors.newFixedThreadPool(2);

    public QueryService(JdbcTemplate jdbc, TransactionTemplate tx, CatalogService catalog, EventBus events,
                        EngineProperties props) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.catalog = catalog;
        this.events = events;
        this.props = props;
    }

    public record SubmitRequest(String sql, JoinStrategy joinStrategy, Long broadcastThresholdBytes, Integer shuffleBuckets) {}

    public SqlPlanner.Options options(SubmitRequest r) {
        return new SqlPlanner.Options(
                r.joinStrategy() == null ? JoinStrategy.AUTO : r.joinStrategy(),
                r.broadcastThresholdBytes() == null ? props.broadcastThresholdBytes() : r.broadcastThresholdBytes(),
                r.shuffleBuckets() == null ? props.shuffleBuckets() : r.shuffleBuckets());
    }

    /** Validates and plans (throws PlanningException with a user-facing message), then creates stage-1 tasks. */
    public long submit(SubmitRequest req) {
        long t0 = System.nanoTime();
        SqlPlanner.Options opts = options(req);
        QueryPlan plan = catalog.planner().plan(req.sql(), opts);
        long planningMs = (System.nanoTime() - t0) / 1_000_000;
        List<TaskSpec> stage1 = StagePlanner.firstStage(plan, catalog.manifest());
        String strategy = plan.join() == null ? "SCAN" : plan.join().strategy().name();

        Long id = tx.execute(status -> {
            GeneratedKeyHolder kh = new GeneratedKeyHolder();
            jdbc.update(con -> {
                PreparedStatement ps = con.prepareStatement("""
                        INSERT INTO queries(sql_text, dataset_version, state, plan_json, strategy, strategy_reason,
                                            stage_count, current_stage, options_json, planning_ms)
                        VALUES (?,?, 'RUNNING', ?,?,?,?, 1, ?, ?)""", Statement.RETURN_GENERATED_KEYS);
                ps.setString(1, req.sql());
                ps.setString(2, catalog.manifest().datasetVersion());
                ps.setString(3, Json.write(plan));
                ps.setString(4, strategy);
                ps.setString(5, plan.join() == null ? null : plan.join().reason());
                ps.setInt(6, StagePlanner.stageCount(plan));
                ps.setString(7, Json.write(opts));
                ps.setLong(8, planningMs);
                return ps;
            }, kh);
            long qid = ((Number) kh.getKeys().get("query_id")).longValue();
            insertTasks(qid, 1, stage1);
            events.publish(qid, "SUBMITTED", null, null, null,
                    "planned in " + planningMs + " ms: " + stage1.size() + " stage-1 tasks, strategy " + strategy
                            + (plan.join() == null ? "" : " (" + plan.join().reason() + ")"));
            return qid;
        });
        if (stage1.isEmpty()) {
            // Empty table: nothing to distribute; still produce the SQL-correct (possibly one-row) result.
            jdbc.update("UPDATE queries SET state = 'MERGING', merge_started_at = clock_timestamp() WHERE query_id = ?", id);
            mergeAsync(id);
        }
        return id;
    }

    void insertTasks(long queryId, int stage, List<TaskSpec> specs) {
        List<Object[]> batch = new ArrayList<>();
        for (int p = 0; p < specs.size(); p++) {
            String taskId = "q-" + queryId + "/s" + stage + "/p" + p;
            batch.add(new Object[]{taskId, queryId, stage, p, specs.get(p).kind().name(), Json.write(specs.get(p))});
        }
        jdbc.batchUpdate("INSERT INTO tasks(task_id, query_id, stage, partition_no, kind, spec_json, state) VALUES (?,?,?,?,?,?, 'PENDING')", batch);
    }

    // ------------------------------------------------------------------ merge


    public void mergeAsync(long queryId) {
        mergePool.submit(() -> merge(queryId));
    }

    private void merge(long queryId) {
        try {
            Map<String, Object> q = jdbc.queryForMap("SELECT plan_json, stage_count, state FROM queries WHERE query_id = ?", queryId);
            if (!"MERGING".equals(q.get("state"))) return;
            QueryPlan plan = Json.read((String) q.get("plan_json"), QueryPlan.class);
            int finalStage = ((Number) q.get("stage_count")).intValue();
            // Read ONLY the accepted output reference of each final-stage partition.
            List<String> refs = jdbc.queryForList(
                    "SELECT accepted_output FROM tasks WHERE query_id = ? AND stage = ? AND state = 'COMMITTED' ORDER BY partition_no",
                    String.class, queryId, finalStage);
            List<Path> files = refs.stream()
                    .map(r -> catalog.workRoot().resolve(r).resolve(com.dsql.core.exec.PartitionExecutor.PART_FILE)).toList();
            ResultMerger.Merged m = ResultMerger.merge(plan, files);
            int n = jdbc.update("""
                    UPDATE queries SET state = 'FINISHED', result_json = ?, merge_ms = ?, finished_at = clock_timestamp()
                    WHERE query_id = ? AND state = 'MERGING'""", Json.write(m.result()), m.stats().mergeMs(), queryId);
            if (n == 1) {
                events.publish(queryId, "FINISHED", null, null, null,
                        "merged " + refs.size() + " accepted partials (" + m.stats().partialRows() + " partial rows -> "
                                + m.stats().mergedGroups() + " groups) in " + m.stats().mergeMs() + " ms; "
                                + m.result().rows().size() + " result rows");
            }
        } catch (Exception e) {
            log.error("merge of query {} failed", queryId, e);
            jdbc.update("UPDATE queries SET state = 'FAILED', error = ?, finished_at = clock_timestamp() WHERE query_id = ?",
                    "merge failed: " + e.getMessage(), queryId);
            events.publish(queryId, "QUERY_FAILED", null, null, null, "merge failed: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ read side

    public List<Map<String, Object>> list(int limit) {
        return jdbc.queryForList("""
                SELECT query_id, sql_text, state, strategy, submitted_at, finished_at,
                       EXTRACT(EPOCH FROM (finished_at - submitted_at)) * 1000 AS elapsed_ms
                FROM queries ORDER BY query_id DESC LIMIT ?""", limit);
    }

    public Optional<Map<String, Object>> snapshot(long queryId, boolean includeEvents) {
        List<Map<String, Object>> qs = jdbc.queryForList("SELECT * FROM queries WHERE query_id = ?", queryId);
        if (qs.isEmpty()) return Optional.empty();
        Map<String, Object> q = qs.get(0);
        Map<String, Object> out = new LinkedHashMap<>();
        QueryPlan plan = Json.read((String) q.get("plan_json"), QueryPlan.class);

        Map<String, Object> query = new LinkedHashMap<>();
        query.put("queryId", queryId);
        query.put("sql", q.get("sql_text"));
        query.put("state", q.get("state"));
        query.put("datasetVersion", q.get("dataset_version"));
        query.put("strategy", q.get("strategy"));
        query.put("strategyReason", q.get("strategy_reason"));
        query.put("stageCount", q.get("stage_count"));
        query.put("currentStage", q.get("current_stage"));
        query.put("error", q.get("error"));
        query.put("submittedAt", ms(q.get("submitted_at")));
        query.put("finishedAt", ms(q.get("finished_at")));
        out.put("query", query);
        if (plan != null) {
            out.put("plan", Map.of("logicalPlan", plan.logicalPlan(), "postOps", plan.postOps(),
                    "join", plan.join() == null ? Map.of() : plan.join(),
                    "aggregate", plan.aggregate() != null,
                    "localTopN", plan.localLimit() == null ? 0 : plan.localLimit()));
        }

        Map<String, List<Map<String, Object>>> attemptsByTask = new HashMap<>();
        for (Map<String, Object> a : jdbc.queryForList("""
                SELECT a.* FROM task_attempts a JOIN tasks t ON t.task_id = a.task_id
                WHERE t.query_id = ? ORDER BY a.task_id, a.attempt""", queryId)) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("attempt", a.get("attempt"));
            m.put("workerId", a.get("worker_id"));
            m.put("status", a.get("status"));
            m.put("outputRef", a.get("output_ref"));
            m.put("reason", a.get("reason"));
            m.put("summary", a.get("summary"));
            m.put("startedAt", ms(a.get("started_at")));
            m.put("finishedAt", ms(a.get("finished_at")));
            m.put("metrics", Json.read((String) a.get("metrics_json"), TaskMetrics.class));
            attemptsByTask.computeIfAbsent((String) a.get("task_id"), k -> new ArrayList<>()).add(m);
        }
        List<Map<String, Object>> tasks = new ArrayList<>();
        for (Map<String, Object> t : jdbc.queryForList("SELECT * FROM tasks WHERE query_id = ? ORDER BY stage, partition_no", queryId)) {
            Map<String, Object> m = new LinkedHashMap<>();
            String id = (String) t.get("task_id");
            TaskSpec spec = Json.read((String) t.get("spec_json"), TaskSpec.class);
            m.put("taskId", id);
            m.put("stage", t.get("stage"));
            m.put("partition", t.get("partition_no"));
            m.put("kind", t.get("kind"));
            m.put("description", spec.describe());
            m.put("state", t.get("state"));
            m.put("attempt", t.get("attempt"));
            m.put("owner", t.get("owner"));
            m.put("acceptedAttempt", t.get("accepted_attempt"));
            m.put("acceptedWorker", t.get("accepted_worker"));
            m.put("acceptedOutput", t.get("accepted_output"));
            m.put("attempts", attemptsByTask.getOrDefault(id, List.of()));
            tasks.add(m);
        }
        out.put("tasks", tasks);
        out.put("breakdown", breakdown(q, tasks));
        if (q.get("result_json") != null) out.put("result", Json.read((String) q.get("result_json"), QueryResult.class));
        if (includeEvents) {
            out.put("events", jdbc.queryForList("""
                    SELECT event_id, type, task_id, attempt, worker_id, message,
                           (EXTRACT(EPOCH FROM ts) * 1000)::bigint AS ts
                    FROM query_events WHERE query_id = ? ORDER BY event_id""", queryId));
        }
        return Optional.of(out);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> breakdown(Map<String, Object> q, List<Map<String, Object>> tasks) {
        Map<String, Object> b = new LinkedHashMap<>();
        Long submitted = ms(q.get("submitted_at")), finished = ms(q.get("finished_at")), mergeStart = ms(q.get("merge_started_at"));
        b.put("planningMs", q.get("planning_ms"));
        b.put("totalMs", finished == null ? null : finished - submitted);
        b.put("mergeMs", q.get("merge_ms"));
        b.put("executionMs", mergeStart == null ? null : mergeStart - submitted);

        long attempts = 0, retries = 0, rejected = 0, expired = 0, failed = 0;
        long acceptedRows = 0, bytesRead = 0, bytesWritten = 0, broadcast = 0, shuffleRead = 0, peakHeap = 0;
        long wastedMs = 0, taskMsSum = 0;
        Map<Integer, long[]> stages = new TreeMap<>(); // stage -> [start, end, tasks, slowestMs]
        Map<String, long[]> perWorker = new TreeMap<>(); // worker -> [accepted, taskMs]
        for (Map<String, Object> t : tasks) {
            int stage = ((Number) t.get("stage")).intValue();
            long[] s = stages.computeIfAbsent(stage, k -> new long[]{Long.MAX_VALUE, 0, 0, 0});
            s[2]++;
            List<Map<String, Object>> as = (List<Map<String, Object>>) t.get("attempts");
            attempts += as.size();
            retries += Math.max(0, as.size() - 1);
            for (Map<String, Object> a : as) {
                TaskMetrics m = (TaskMetrics) a.get("metrics");
                String status = (String) a.get("status");
                Long st = (Long) a.get("startedAt"), fi = (Long) a.get("finishedAt");
                if (st != null) s[0] = Math.min(s[0], st);
                if (fi != null) s[1] = Math.max(s[1], fi);
                switch (status) {
                    case "REJECTED" -> rejected++;
                    case "LEASE_EXPIRED" -> expired++;
                    case "FAILED" -> failed++;
                    default -> { }
                }
                if (m == null) continue;
                peakHeap = Math.max(peakHeap, m.peakHeapBytes);
                bytesRead += m.bytesRead;
                broadcast += m.broadcastBytes;
                if ("ACCEPTED".equals(status)) {
                    acceptedRows += m.rowsScanned;
                    bytesWritten += m.bytesWritten;
                    shuffleRead += m.shuffleBytesRead;
                    taskMsSum += m.elapsedMs;
                    s[3] = Math.max(s[3], m.elapsedMs);
                    long[] w = perWorker.computeIfAbsent((String) a.get("workerId"), k -> new long[2]);
                    w[0]++;
                    w[1] += m.elapsedMs;
                } else {
                    wastedMs += m.elapsedMs;
                }
            }
        }
        List<Map<String, Object>> stageList = new ArrayList<>();
        stages.forEach((k, v) -> stageList.add(Map.of("stage", k, "tasks", v[2],
                "wallMs", v[1] == 0 || v[0] == Long.MAX_VALUE ? 0 : v[1] - v[0], "slowestTaskMs", v[3])));
        List<Map<String, Object>> workers = new ArrayList<>();
        perWorker.forEach((k, v) -> workers.add(Map.of("workerId", k, "acceptedTasks", v[0], "taskMs", v[1])));
        b.put("stages", stageList);
        b.put("workers", workers);
        b.put("attempts", attempts);
        b.put("retries", retries);
        b.put("rejectedAttempts", rejected);
        b.put("expiredLeases", expired);
        b.put("failedAttempts", failed);
        b.put("rowsScannedAccepted", acceptedRows);
        b.put("bytesReadAllAttempts", bytesRead);
        b.put("bytesWrittenAccepted", bytesWritten);
        b.put("broadcastBytes", broadcast);
        b.put("shuffleBytesRead", shuffleRead);
        b.put("peakWorkerHeapBytes", peakHeap);
        b.put("acceptedTaskMsSum", taskMsSum);
        b.put("wastedTaskMs", wastedMs);
        return b;
    }

    static Long ms(Object ts) {
        if (ts instanceof Timestamp t) return t.getTime();
        if (ts instanceof java.time.OffsetDateTime o) return o.toInstant().toEpochMilli();
        return null;
    }
}
