package com.dsql.coordinator.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

@Service
public class WorkerRegistry {
    private final JdbcTemplate jdbc;
    private final HttpClient http;
    private final EventBus events;

    public WorkerRegistry(JdbcTemplate jdbc, HttpClient http, EventBus events) {
        this.jdbc = jdbc;
        this.http = http;
        this.events = events;
    }

    public List<Map<String, Object>> list() {
        return jdbc.queryForList("""
                SELECT w.worker_id, w.url, w.state, w.current_task, w.current_attempt, w.chaos,
                       (EXTRACT(EPOCH FROM w.last_heartbeat) * 1000)::bigint AS last_heartbeat,
                       (EXTRACT(EPOCH FROM (clock_timestamp() - w.last_heartbeat)) * 1000)::bigint AS heartbeat_age_ms,
                       (SELECT count(*) FROM tasks t WHERE t.accepted_worker = w.worker_id) AS accepted_tasks
                FROM workers w
                WHERE w.last_heartbeat > clock_timestamp() - interval '10 minutes'
                ORDER BY w.worker_id""");
    }

    /** Forwards a chaos command (pause/freeze/crash) to the worker's admin endpoint. */
    public String chaos(String workerId, String action, int seconds) throws Exception {
        String url = jdbc.queryForObject("SELECT url FROM workers WHERE worker_id = ?", String.class, workerId);
        HttpRequest req = HttpRequest.newBuilder(URI.create(url + "/admin/chaos?action=" + action + "&seconds=" + seconds))
                .timeout(Duration.ofSeconds(3)).POST(HttpRequest.BodyPublishers.noBody()).build();
        String body;
        try {
            body = http.send(req, HttpResponse.BodyHandlers.ofString()).body();
        } catch (java.io.IOException e) {
            if (!"CRASH".equals(action)) throw e;
            body = "worker process exited";
        }
        Map<String, Object> cur = jdbc.queryForMap(
                "SELECT current_task, current_attempt FROM workers WHERE worker_id = ?", workerId);
        Long queryId = cur.get("current_task") == null ? null : jdbc.query(
                "SELECT query_id FROM tasks WHERE task_id = ?", rs -> rs.next() ? rs.getLong(1) : null, cur.get("current_task"));
        events.publish(queryId, "CHAOS", (String) cur.get("current_task"), (Integer) cur.get("current_attempt"), workerId,
                "chaos: " + action + " " + workerId + (seconds > 0 ? " for " + seconds + "s" : "")
                        + (cur.get("current_task") == null ? "" : " while holding " + cur.get("current_task")));
        return body;
    }

    @Scheduled(fixedDelay = 1000)
    public void tick() {
        events.pushTick(Map.of("ts", System.currentTimeMillis()));
    }
}
