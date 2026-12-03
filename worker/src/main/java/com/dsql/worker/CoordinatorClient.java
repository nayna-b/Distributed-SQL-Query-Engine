package com.dsql.worker;

import com.dsql.core.exec.TaskMetrics;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class CoordinatorClient {
    public static final ObjectMapper JSON = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final String base;

    public CoordinatorClient(WorkerProperties props) {
        this.base = props.coordinatorUrl();
    }

    public record Assignment(String taskId, long queryId, int stage, int partition, int attempt, String kind,
                             String specJson, String planJson, String outputRef, long leaseMs) {}

    public static class HttpStatusException extends IOException {
        final int status;
        HttpStatusException(int status, String body) { super("HTTP " + status + ": " + body); this.status = status; }
    }

    public Assignment claim(String workerId, String url) throws IOException, InterruptedException {
        HttpResponse<String> r = post("/api/worker/claim", Map.of("workerId", workerId, "url", url));
        if (r.statusCode() == 204) return null;
        return JSON.readValue(r.body(), Assignment.class);
    }

    public boolean heartbeat(String workerId, String url, String state, String taskId, Integer attempt, String chaos)
            throws IOException, InterruptedException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workerId", workerId);
        body.put("url", url);
        body.put("state", state);
        body.put("taskId", taskId);
        body.put("attempt", attempt);
        body.put("chaos", chaos);
        HttpResponse<String> r = post("/api/worker/heartbeat", body);
        return JSON.readTree(r.body()).path("leaseValid").asBoolean(true);
    }

    public JsonNode complete(String workerId, Assignment a, TaskMetrics m) throws IOException, InterruptedException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("workerId", workerId);
        body.put("taskId", a.taskId());
        body.put("attempt", a.attempt());
        body.put("outputRef", a.outputRef());
        body.put("metrics", m);
        return JSON.readTree(post("/api/worker/complete", body).body());
    }

    public void fail(String workerId, Assignment a, String error) throws IOException, InterruptedException {
        post("/api/worker/fail", Map.of("workerId", workerId, "taskId", a.taskId(), "attempt", a.attempt(),
                "error", error == null ? "unknown" : error));
    }

    private HttpResponse<String> post(String path, Object body) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                .build();
        HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() >= 300 && r.statusCode() != 204) throw new HttpStatusException(r.statusCode(), r.body());
        return r;
    }
}
