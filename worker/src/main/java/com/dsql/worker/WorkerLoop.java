package com.dsql.worker;

import com.dsql.core.catalog.Manifest;
import com.dsql.core.exec.ExecContext;
import com.dsql.core.exec.PartitionExecutor;
import com.dsql.core.exec.TaskMetrics;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.TaskSpec;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Pull-based worker: request a task, run it, publish it, repeat. Faster workers simply pull more tasks.
 * A separate thread renews the lease of the current attempt; if the coordinator says the lease is gone,
 * the attempt stops at the next checkpoint (its output, if any, would be rejected anyway).
 */
@Component
public class WorkerLoop {
    private static final Logger log = LoggerFactory.getLogger(WorkerLoop.class);

    private final WorkerProperties props;
    private final CoordinatorClient client;
    private final Chaos chaos;
    private final org.springframework.core.env.Environment env;

    private Manifest manifest;
    private Path datasetRoot;
    private Path workRoot;
    private String workerId;
    private String url;
    private volatile boolean running = true;
    private volatile CoordinatorClient.Assignment current;
    private volatile boolean leaseLost;
    private volatile String state = "STARTING";
    private final Map<Long, QueryPlan> planCache = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
        @Override protected boolean removeEldestEntry(Map.Entry<Long, QueryPlan> e) { return size() > 8; }
    });
    /** Broadcast hash tables, scoped per query: each worker loads the small side once per query. */
    private final Map<Long, Map<String, Object>> broadcastCache = Collections.synchronizedMap(new LinkedHashMap<>(4, 0.75f, true) {
        @Override protected boolean removeEldestEntry(Map.Entry<Long, Map<String, Object>> e) { return size() > 2; }
    });

    static final class LeaseLostException extends RuntimeException {
        LeaseLostException(String m) { super(m); }
    }

    public WorkerLoop(WorkerProperties props, CoordinatorClient client, Chaos chaos,
                      org.springframework.core.env.Environment env) {
        this.props = props;
        this.client = client;
        this.chaos = chaos;
        this.env = env;
    }

    @PostConstruct
    void init() throws Exception {
        Path mf = Path.of(props.manifest()).toAbsolutePath();
        manifest = Manifest.load(mf);
        datasetRoot = mf.getParent();
        workRoot = Path.of(props.workRoot()).toAbsolutePath();
        Files.createDirectories(workRoot);
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() throws Exception {
        String host = InetAddress.getLocalHost().getHostName();
        String port = env.getProperty("local.server.port", env.getProperty("server.port", "8081"));
        workerId = props.id() == null || props.id().isBlank() ? "worker-" + host + "-" + port : props.id();
        url = props.advertisedUrl() == null || props.advertisedUrl().isBlank() ? "http://localhost:" + port : props.advertisedUrl();
        log.info("{} starting; coordinator={} dataset={} work={}", workerId, props.coordinatorUrl(),
                manifest.datasetVersion(), workRoot);
        Thread hb = new Thread(this::heartbeatLoop, "heartbeat");
        hb.setDaemon(true);
        hb.start();
        Thread loop = new Thread(this::runLoop, "task-loop");
        loop.setDaemon(true);
        loop.start();
    }

    @PreDestroy
    void stop() {
        running = false;
    }

    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("workerId", workerId);
        m.put("state", state);
        m.put("task", current == null ? null : current.taskId());
        m.put("attempt", current == null ? null : current.attempt());
        m.put("chaos", chaos.describe());
        return m;
    }

    // ------------------------------------------------------------------ heartbeats

    private void heartbeatLoop() {
        while (running) {
            try {
                if (!chaos.frozen() && !"PAUSED_BEFORE_COMMIT".equals(state)) {
                    CoordinatorClient.Assignment a = current;
                    boolean valid = client.heartbeat(workerId, url, state, a == null ? null : a.taskId(),
                            a == null ? null : a.attempt(), chaos.describe());
                    if (!valid && a != null && a == current && !leaseLost) {
                        leaseLost = true;
                        log.warn("lease lost for {} attempt {}", a.taskId(), a.attempt());
                    }
                }
            } catch (Exception e) {
                log.debug("heartbeat failed: {}", e.getMessage());
            }
            sleep(props.heartbeatMs());
        }
    }

    // ------------------------------------------------------------------ task loop

    private void runLoop() {
        while (running) {
            try {
                chaos.awaitThaw();
                state = "IDLE";
                CoordinatorClient.Assignment a = client.claim(workerId, url);
                if (a == null) {
                    sleep(props.pollMs());
                    continue;
                }
                runTask(a);
            } catch (Exception e) {
                log.debug("loop: {}", e.getMessage());
                sleep(1000);
            }
        }
    }

    private void runTask(CoordinatorClient.Assignment a) throws Exception {
        leaseLost = false;
        current = a;
        state = "RUNNING";
        log.info("running {} attempt {} ({})", a.taskId(), a.attempt(), a.kind());
        try {
            QueryPlan plan = planCache.computeIfAbsent(a.queryId(), q -> read(a.planJson(), QueryPlan.class));
            TaskSpec spec = read(a.specJson(), TaskSpec.class);
            Runnable checkpoint = () -> {
                chaos.awaitThaw();
                if (leaseLost) throw new LeaseLostException("lease for " + a.taskId() + " attempt " + a.attempt() + " was lost");
            };
            pace(checkpoint);

            Files.createDirectories(workRoot.resolve(a.outputRef()).getParent());
            PartitionExecutor exec = new PartitionExecutor(new ExecContext(manifest, datasetRoot, workRoot, checkpoint,
                    broadcastCache.computeIfAbsent(a.queryId(), q -> new java.util.concurrent.ConcurrentHashMap<>())));
            TaskMetrics m = exec.execute(plan, spec, a.outputRef());

            int pause = chaos.takePauseBeforeCommit();
            if (pause > 0) {
                // Output is fully written. Go silent (no heartbeats) long enough for the lease to expire.
                state = "PAUSED_BEFORE_COMMIT";
                log.warn("chaos: finished {} attempt {} but pausing {}s before reporting", a.taskId(), a.attempt(), pause);
                sleep(pause * 1000L);
            }
            chaos.awaitThaw();
            state = "COMMITTING";
            commitWithRetry(a, m);
        } catch (LeaseLostException e) {
            log.warn("abandoning {}: {}", a.taskId(), e.getMessage());
        } catch (Exception e) {
            log.error("task {} attempt {} failed", a.taskId(), a.attempt(), e);
            try {
                client.fail(workerId, a, e.getClass().getSimpleName() + ": " + e.getMessage());
            } catch (Exception ignored) {
            }
        } finally {
            current = null;
            state = "IDLE";
        }
    }

    /**
     * Completion is idempotent on the coordinator, so retrying after a lost response is always safe:
     * the retry returns ALREADY_ACCEPTED instead of counting the partition twice.
     */
    private void commitWithRetry(CoordinatorClient.Assignment a, TaskMetrics m) throws InterruptedException {
        long backoff = 200;
        for (int i = 1; i <= 12 && running; i++) {
            try {
                JsonNode r = client.complete(workerId, a, m);
                log.info("complete {} attempt {} -> {} {}", a.taskId(), a.attempt(), r.path("outcome").asText(),
                        r.path("reason").asText(""));
                return;
            } catch (Exception e) {
                log.warn("completion of {} attempt {} not acknowledged (try {}): {} - retrying", a.taskId(), a.attempt(), i, e.getMessage());
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, 3000);
            }
        }
    }

    private void pace(Runnable checkpoint) {
        long until = System.currentTimeMillis() + chaos.pacingMs(props.demoPacingMs());
        while (System.currentTimeMillis() < until) {
            checkpoint.run();
            sleep(Math.min(100, Math.max(1, until - System.currentTimeMillis())));
        }
    }

    private static <T> T read(String json, Class<T> type) {
        try {
            return CoordinatorClient.JSON.readValue(json, type);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
