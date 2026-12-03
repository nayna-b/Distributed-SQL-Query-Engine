package com.dsql.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

/** Talks to the coordinator's public API. */
public final class EngineClient {
    static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final String base;

    public EngineClient(String base) {
        this.base = base.replaceAll("/$", "");
    }

    public long submit(String sql, Map<String, Object> options) throws Exception {
        Map<String, Object> body = new java.util.LinkedHashMap<>(options);
        body.put("sql", sql);
        HttpResponse<String> r = send(HttpRequest.newBuilder(URI.create(base + "/api/queries"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))));
        JsonNode n = JSON.readTree(r.body());
        if (r.statusCode() >= 300) throw new IllegalStateException("submit failed: " + n.path("error").asText(r.body()));
        return n.get("queryId").asLong();
    }

    /** Polls until the query is FINISHED or FAILED and returns the full snapshot. */
    public JsonNode await(long id, Duration timeout) throws Exception {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            JsonNode s = snapshot(id, false);
            String state = s.path("query").path("state").asText();
            if (state.equals("FINISHED") || state.equals("FAILED")) return snapshot(id, true);
            Thread.sleep(100);
        }
        throw new IllegalStateException("query " + id + " did not finish within " + timeout);
    }

    public JsonNode run(String sql, Map<String, Object> options) throws Exception {
        JsonNode s = await(submit(sql, options), Duration.ofMinutes(10));
        if (!"FINISHED".equals(s.path("query").path("state").asText())) {
            throw new IllegalStateException("query failed: " + s.path("query").path("error").asText());
        }
        return s;
    }

    public JsonNode snapshot(long id, boolean events) throws Exception {
        return JSON.readTree(get("/api/queries/" + id + "?events=" + events));
    }

    public JsonNode workers() throws Exception {
        return JSON.readTree(get("/api/workers"));
    }

    public JsonNode catalog() throws Exception {
        return JSON.readTree(get("/api/catalog"));
    }

    public String chaos(String worker, String action, int seconds) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(base + "/api/workers/" + URLEncoder.encode(worker, StandardCharsets.UTF_8)
                + "/chaos?action=" + action + "&seconds=" + seconds)).POST(HttpRequest.BodyPublishers.noBody())).body();
    }

    public void dropAcks(int n) throws Exception {
        send(HttpRequest.newBuilder(URI.create(base + "/api/admin/faults?dropAcks=" + n)).POST(HttpRequest.BodyPublishers.noBody()));
    }

    private String get(String path) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(base + path)).GET()).body();
    }

    private HttpResponse<String> send(HttpRequest.Builder b) throws IOException, InterruptedException {
        return http.send(b.timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
