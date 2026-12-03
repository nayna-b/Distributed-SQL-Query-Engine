package com.dsql.bench;

import com.fasterxml.jackson.databind.JsonNode;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Benchmark and verification harness.
 *
 * <pre>
 *   load-reference  --dataset DIR                 load the same input into the reference PostgreSQL
 *   correctness                                   run the query suite on the engine and PostgreSQL, compare full results
 *   scenario late-worker|crash|lost-ack           failure scenarios, each verified against PostgreSQL
 *   scaling --label L --runs N                    median runtime of the sample query, appended to results/scaling.csv
 *   joins --runs N                                broadcast vs partitioned join metrics, appended to results/joins.csv
 *
 * common: --engine http://localhost:8080  --pg jdbc:postgresql://localhost:54329/reference --pg-user postgres --pg-password ""
 * </pre>
 */
public final class Bench {

    record Query(String name, String sql, Map<String, Object> options) {}

    private final Map<String, String> args;
    private final EngineClient engine;

    Bench(Map<String, String> args) {
        this.args = args;
        this.engine = new EngineClient(args.getOrDefault("engine", "http://localhost:8080"));
    }

    public static void main(String[] argv) throws Exception {
        if (argv.length == 0) {
            System.err.println("usage: bench <load-reference|correctness|scenario|scaling|joins> [options]");
            System.exit(2);
        }
        Map<String, String> a = new LinkedHashMap<>();
        List<String> positional = new ArrayList<>();
        for (int i = 1; i < argv.length; i++) {
            if (argv[i].startsWith("--")) {
                String k = argv[i].substring(2);
                String v = i + 1 < argv.length && !argv[i + 1].startsWith("--") ? argv[++i] : "true";
                a.put(k, v);
            } else {
                positional.add(argv[i]);
            }
        }
        Bench b = new Bench(a);
        boolean ok = switch (argv[0]) {
            case "load-reference" -> b.loadReference();
            case "correctness" -> b.correctness();
            case "scenario" -> b.scenario(positional.isEmpty() ? "late-worker" : positional.get(0));
            case "scaling" -> b.scaling();
            case "joins" -> b.joins();
            default -> throw new IllegalArgumentException("unknown command " + argv[0]);
        };
        System.exit(ok ? 0 : 1);
    }

    Connection pg() throws Exception {
        return DriverManager.getConnection(
                args.getOrDefault("pg", "jdbc:postgresql://localhost:54329/reference"),
                args.getOrDefault("pg-user", "postgres"),
                args.getOrDefault("pg-password", ""));
    }

    // ------------------------------------------------------------------ load-reference

    boolean loadReference() throws Exception {
        Path ds = Path.of(args.getOrDefault("dataset", "data/datasets/nyc-yellow-2024-01"));
        Path ref = ds.resolve("reference");
        try (Connection c = pg(); Statement s = c.createStatement()) {
            s.execute(Files.readString(ref.resolve("schema.sql")));
            CopyManager cm = c.unwrap(PGConnection.class).getCopyAPI();
            for (String t : List.of("trips", "zones")) {
                long t0 = System.nanoTime();
                try (Reader r = Files.newBufferedReader(ref.resolve(t + ".csv"), StandardCharsets.UTF_8)) {
                    long n = cm.copyIn("COPY " + t + " FROM STDIN WITH (FORMAT csv)", r);
                    System.out.printf("loaded %,d rows into reference.%s in %d ms%n", n, t, (System.nanoTime() - t0) / 1_000_000);
                }
            }
            s.execute("ANALYZE");
            s.execute("CREATE TABLE IF NOT EXISTS dataset_info(version TEXT)");
            s.execute("DELETE FROM dataset_info");
            String version = EngineClient.JSON.readTree(ds.resolve("manifest.json").toFile()).path("datasetVersion").asText();
            s.execute("INSERT INTO dataset_info VALUES ('" + version.replace("'", "") + "')");
            System.out.println("reference database now holds dataset " + version);
        }
        return true;
    }

    void checkSameDataset(Connection pg) throws Exception {
        String engineVersion = engine.catalog().path("datasetVersion").asText();
        String refVersion;
        try (Statement s = pg.createStatement(); var rs = s.executeQuery("SELECT version FROM dataset_info")) {
            refVersion = rs.next() ? rs.getString(1) : "(none)";
        }
        if (!engineVersion.equals(refVersion)) {
            throw new IllegalStateException("engine serves dataset " + engineVersion + " but reference DB holds " + refVersion
                    + " - run load-reference first");
        }
        System.out.println("dataset version: " + engineVersion + " (engine and reference agree)");
    }

    // ------------------------------------------------------------------ correctness

    static List<Query> suite() throws Exception {
        try (InputStream in = Bench.class.getResourceAsStream("/queries/suite.sql")) {
            String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            List<Query> out = new ArrayList<>();
            for (String block : text.split("(?m)^-- name: ")) {
                if (block.isBlank()) continue;
                String name = block.substring(0, block.indexOf('\n')).trim();
                Map<String, Object> opts = new LinkedHashMap<>();
                StringBuilder sql = new StringBuilder();
                for (String line : block.substring(block.indexOf('\n') + 1).split("\n")) {
                    if (line.startsWith("-- options:")) {
                        for (String kv : line.substring(11).trim().split("\\s+")) {
                            String[] p = kv.split("=");
                            opts.put(p[0], p[1]);
                        }
                    } else if (!line.startsWith("--")) {
                        sql.append(line).append('\n');
                    }
                }
                out.add(new Query(name, sql.toString().trim().replaceAll(";$", ""), opts));
            }
            return out;
        }
    }

    boolean correctness() throws Exception {
        List<Query> qs = suite();
        String only = args.get("only");
        int pass = 0, fail = 0;
        List<String> report = new ArrayList<>();
        try (Connection c = pg()) {
            checkSameDataset(c);
            for (Query q : qs) {
                if (only != null && !q.name().equals(only)) continue;
                JsonNode snap = engine.run(q.sql(), q.options());
                long t0 = System.nanoTime();
                List<List<Object>> ref = ResultComparator.reference(c, q.sql());
                long pgMs = (System.nanoTime() - t0) / 1_000_000;
                ResultComparator.Outcome o = ResultComparator.compare(q.sql(), snap.path("result"), ref);
                String line = String.format("%-4s %-34s rows=%-5d engine=%5d ms  postgres=%5d ms  %s  [%s]",
                        o.match() ? "PASS" : "FAIL", q.name(), o.engineRows(),
                        snap.path("breakdown").path("totalMs").asLong(), pgMs,
                        snap.path("query").path("strategy").asText(), o.match() ? o.detail() : o.detail());
                System.out.println(line);
                report.add(line);
                if (o.match()) pass++; else fail++;
            }
        }
        System.out.printf("%n%d passed, %d failed%n", pass, fail);
        appendResult("correctness.txt", "# " + Instant.now() + " " + engine.catalog().path("datasetVersion").asText() + "\n"
                + String.join("\n", report) + "\n" + pass + " passed, " + fail + " failed\n\n");
        return fail == 0;
    }

    // ------------------------------------------------------------------ scenarios

    static final String SAMPLE = """
            SELECT pickup_zone_id, COUNT(*) AS trips, SUM(fare_amount) AS revenue
            FROM trips
            WHERE fare_amount > 0
            GROUP BY pickup_zone_id
            ORDER BY revenue DESC, pickup_zone_id
            LIMIT 10""";

    boolean scenario(String name) throws Exception {
        try (Connection c = pg()) {
            checkSameDataset(c);
            List<List<Object>> ref = ResultComparator.reference(c, SAMPLE);
            List<String> workers = liveWorkers();
            if (workers.size() < 2) throw new IllegalStateException("need at least 2 live workers, found " + workers);
            int pace = Integer.parseInt(args.getOrDefault("pace", "2"));
            for (String w : workers) engine.chaos(w, "PACE", pace);
            try {
                return switch (name) {
                    case "late-worker" -> lateWorker(ref, workers);
                    case "crash" -> crash(ref, workers);
                    case "lost-ack" -> lostAck(ref);
                    default -> throw new IllegalArgumentException("unknown scenario " + name);
                };
            } finally {
                for (String w : liveWorkers()) {
                    try { engine.chaos(w, "PACE", 0); engine.chaos(w, "RESUME", 0); } catch (Exception ignored) { }
                }
            }
        }
    }

    /** Pause a worker after it computed its partition, let another take over, then let the original report late. */
    boolean lateWorker(List<List<Object>> ref, List<String> workers) throws Exception {
        int pauseSeconds = Integer.parseInt(args.getOrDefault("pause", "10"));
        long id = engine.submit(SAMPLE, Map.of());
        String victim = waitForBusyWorker(workers);
        System.out.println("pausing " + victim + " before commit for " + pauseSeconds + "s");
        engine.chaos(victim, "PAUSE_BEFORE_COMMIT", pauseSeconds);
        JsonNode s = engine.await(id, Duration.ofMinutes(5));
        Thread.sleep((pauseSeconds + 3) * 1000L); // let the late completion arrive
        s = engine.snapshot(id, true);
        boolean resultOk = printResultCheck(s, ref);

        boolean sawDouble = false;
        for (JsonNode t : s.path("tasks")) {
            JsonNode as = t.path("attempts");
            if (as.size() < 2) continue;
            List<String> desc = new ArrayList<>();
            boolean rejected = false, accepted = false;
            Set<String> summaries = new HashSet<>();
            for (JsonNode a : as) {
                desc.add("a" + a.path("attempt").asInt() + "@" + a.path("workerId").asText() + "=" + a.path("status").asText()
                        + (a.hasNonNull("summary") ? " {" + a.path("summary").asText() + "}" : ""));
                if (a.path("status").asText().equals("REJECTED")) rejected = true;
                if (a.path("status").asText().equals("ACCEPTED")) accepted = true;
                if (a.hasNonNull("summary")) summaries.add(a.path("summary").asText());
            }
            System.out.println("  " + t.path("taskId").asText() + ": " + String.join("  |  ", desc));
            if (rejected && accepted) {
                sawDouble = true;
                System.out.println("    -> both attempts produced output" + (summaries.size() == 1 ? " with IDENTICAL partial results" : "")
                        + "; only attempt " + t.path("acceptedAttempt").asInt() + " was published");
            }
        }
        System.out.println(sawDouble ? "PASS late result was rejected and did not change the answer"
                : "FAIL no partition was executed twice - increase --pause or --pace");
        return resultOk && sawDouble;
    }

    /** Kill a worker mid-query. Its unfinished task is reassigned; its committed tasks stay accepted. */
    boolean crash(List<List<Object>> ref, List<String> workers) throws Exception {
        long id = engine.submit(SAMPLE, Map.of());
        // Wait for a worker that has already published at least one partition AND is running another,
        // so the test proves both halves: its unfinished task is retried, its finished ones are kept.
        String victim = null;
        Set<String> committedByVictim = new HashSet<>();
        long deadline = System.currentTimeMillis() + 60_000;
        while (victim == null && System.currentTimeMillis() < deadline) {
            JsonNode snap = engine.snapshot(id, false);
            Map<String, Set<String>> published = new HashMap<>();
            for (JsonNode t : snap.path("tasks")) {
                String w = t.path("acceptedWorker").asText(null);
                if (w != null) published.computeIfAbsent(w, k -> new HashSet<>()).add(t.path("taskId").asText());
            }
            for (JsonNode w : engine.workers()) {
                String wid = w.path("worker_id").asText();
                if (workers.contains(wid) && "RUNNING".equals(w.path("state").asText()) && published.containsKey(wid)) {
                    victim = wid;
                    committedByVictim = published.get(wid);
                    break;
                }
            }
            Thread.sleep(50);
        }
        if (victim == null) throw new IllegalStateException("no worker was mid-task after publishing a partition");
        System.out.println("crashing " + victim + " (it has already published " + committedByVictim.size() + " partitions)");
        engine.chaos(victim, "CRASH", 0);
        JsonNode s = engine.await(id, Duration.ofMinutes(5));
        boolean resultOk = printResultCheck(s, ref);
        boolean retried = false, kept = true;
        for (JsonNode t : s.path("tasks")) {
            boolean victimLost = false;
            for (JsonNode a : t.path("attempts")) {
                if (a.path("workerId").asText().equals(victim) && !a.path("status").asText().equals("ACCEPTED")) victimLost = true;
            }
            if (victimLost) {
                retried = true;
                System.out.println("  " + t.path("taskId").asText() + " reassigned: accepted attempt " + t.path("acceptedAttempt").asInt()
                        + " from " + t.path("acceptedWorker").asText());
            }
            if (committedByVictim.contains(t.path("taskId").asText()) && !victim.equals(t.path("acceptedWorker").asText())) kept = false;
        }
        System.out.println((retried ? "PASS" : "FAIL") + " unfinished task was reassigned");
        System.out.println((kept ? "PASS" : "FAIL") + " partitions the crashed worker had already published stayed accepted");
        System.out.println("note: " + victim + " is gone now; restart it (docker compose restarts it automatically)");
        return resultOk && retried && kept;
    }

    /** Coordinator commits, then drops the response. The worker retries and must get the same outcome. */
    boolean lostAck(List<List<Object>> ref) throws Exception {
        engine.dropAcks(1);
        long id = engine.submit(SAMPLE, Map.of());
        JsonNode s = engine.await(id, Duration.ofMinutes(5));
        boolean resultOk = printResultCheck(s, ref);
        String dropped = null;
        boolean dup = false;
        for (JsonNode e : s.path("events")) {
            if (e.path("type").asText().equals("ACK_DROPPED")) dropped = e.path("task_id").asText();
            if (e.path("type").asText().equals("DUPLICATE_ACK") && e.path("task_id").asText().equals(dropped)) dup = true;
        }
        boolean single = false;
        for (JsonNode t : s.path("tasks")) {
            if (t.path("taskId").asText().equals(dropped)) {
                single = t.path("attempts").size() == 1 && t.path("acceptedAttempt").asInt() == 1;
                System.out.println("  " + dropped + ": attempts=" + t.path("attempts").size() + " accepted=a" + t.path("acceptedAttempt").asInt());
            }
        }
        System.out.println((dropped != null ? "PASS" : "FAIL") + " acknowledgment for " + dropped + " was dropped after commit");
        System.out.println((dup ? "PASS" : "FAIL") + " worker retried and received ALREADY_ACCEPTED");
        System.out.println((single ? "PASS" : "FAIL") + " the partition is published exactly once");
        return resultOk && dropped != null && dup && single;
    }

    boolean printResultCheck(JsonNode s, List<List<Object>> ref) {
        if (!"FINISHED".equals(s.path("query").path("state").asText())) {
            System.out.println("FAIL query did not finish: " + s.path("query").path("error").asText());
            return false;
        }
        ResultComparator.Outcome o = ResultComparator.compare(SAMPLE, s.path("result"), ref);
        System.out.println((o.match() ? "PASS" : "FAIL") + " result matches PostgreSQL exactly (" + o.detail() + ")");
        JsonNode b = s.path("breakdown");
        System.out.printf("  attempts=%d retries=%d rejected=%d expiredLeases=%d total=%d ms%n",
                b.path("attempts").asInt(), b.path("retries").asInt(), b.path("rejectedAttempts").asInt(),
                b.path("expiredLeases").asInt(), b.path("totalMs").asLong());
        return o.match();
    }

    String waitForBusyWorker(List<String> workers) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (JsonNode w : engine.workers()) {
                if (workers.contains(w.path("worker_id").asText()) && w.hasNonNull("current_task")
                        && "RUNNING".equals(w.path("state").asText())) {
                    return w.path("worker_id").asText();
                }
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("no worker picked up a task");
    }

    List<String> liveWorkers() throws Exception {
        List<String> out = new ArrayList<>();
        for (JsonNode w : engine.workers()) if (w.path("heartbeat_age_ms").asLong() < 5000) out.add(w.path("worker_id").asText());
        return out;
    }

    // ------------------------------------------------------------------ scaling & joins

    boolean scaling() throws Exception {
        int runs = Integer.parseInt(args.getOrDefault("runs", "5"));
        int warmup = Integer.parseInt(args.getOrDefault("warmup", "1"));
        String sql = args.containsKey("sql") ? args.get("sql") : SAMPLE;
        int workers = liveWorkers().size();
        String label = args.getOrDefault("label", "workers=" + workers);
        for (int i = 0; i < warmup; i++) engine.run(sql, Map.of());
        List<Long> total = new ArrayList<>(), exec = new ArrayList<>();
        for (int i = 0; i < runs; i++) {
            JsonNode s = engine.run(sql, Map.of());
            total.add(s.path("breakdown").path("totalMs").asLong());
            exec.add(s.path("breakdown").path("executionMs").asLong());
            System.out.printf("  run %d: total %d ms (execution %d ms)%n", i + 1, total.get(i), exec.get(i));
        }
        JsonNode cat = engine.catalog();
        long rows = 0, bytes = 0;
        for (JsonNode t : cat.path("tables")) if (t.path("name").asText().equals("trips")) { rows = t.path("rows").asLong(); bytes = t.path("bytes").asLong(); }
        String row = String.join(",", Instant.now().toString(), label, String.valueOf(workers),
                cat.path("datasetVersion").asText(), String.valueOf(rows), String.valueOf(bytes), String.valueOf(runs),
                String.valueOf(median(total)), String.valueOf(median(exec)), String.valueOf(Collections.min(total)),
                String.valueOf(Collections.max(total)), hardware());
        appendCsv("scaling.csv", "timestamp,label,workers,dataset,input_rows,input_bytes,runs,median_total_ms,median_execution_ms,min_ms,max_ms,hardware", row);
        System.out.printf("%s: median %d ms over %d runs (%d workers, %,d rows)%n", label, median(total), runs, workers, rows);
        return true;
    }

    boolean joins() throws Exception {
        int runs = Integer.parseInt(args.getOrDefault("runs", "3"));
        String sql = args.getOrDefault("sql", """
                SELECT z.borough, COUNT(*) AS trips, SUM(t.fare_amount) AS revenue
                FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id
                WHERE t.fare_amount > 0 GROUP BY z.borough ORDER BY revenue DESC, z.borough""");
        JsonNode cat = engine.catalog();
        long dimRows = 0, dimBytes = 0;
        for (JsonNode t : cat.path("tables")) if (t.path("name").asText().equals("zones")) { dimRows = t.path("rows").asLong(); dimBytes = t.path("bytes").asLong(); }
        for (String strategy : List.of("BROADCAST", "PARTITIONED")) {
            List<Long> total = new ArrayList<>();
            JsonNode last = null;
            engine.run(sql, Map.of("joinStrategy", strategy)); // warm-up
            for (int i = 0; i < runs; i++) {
                last = engine.run(sql, Map.of("joinStrategy", strategy));
                total.add(last.path("breakdown").path("totalMs").asLong());
            }
            JsonNode b = last.path("breakdown");
            long moved = strategy.equals("BROADCAST") ? b.path("broadcastBytes").asLong() : b.path("shuffleBytesRead").asLong();
            String row = String.join(",", Instant.now().toString(), cat.path("datasetVersion").asText(), String.valueOf(dimRows),
                    String.valueOf(dimBytes), strategy, String.valueOf(runs), String.valueOf(median(total)),
                    String.valueOf(moved), String.valueOf(b.path("peakWorkerHeapBytes").asLong()), String.valueOf(liveWorkers().size()), hardware());
            appendCsv("joins.csv", "timestamp,dataset,lookup_rows,lookup_bytes,strategy,runs,median_total_ms,bytes_moved,peak_worker_heap_bytes,workers,hardware", row);
            System.out.printf("%-11s median %6d ms  bytes moved %,14d  peak worker heap %,d%n", strategy, median(total), moved,
                    b.path("peakWorkerHeapBytes").asLong());
        }
        return true;
    }

    static long median(List<Long> xs) {
        List<Long> s = new ArrayList<>(xs);
        Collections.sort(s);
        int n = s.size();
        return n % 2 == 1 ? s.get(n / 2) : (s.get(n / 2 - 1) + s.get(n / 2)) / 2;
    }

    static String hardware() {
        return "\"" + System.getProperty("os.name") + " " + System.getProperty("os.arch") + ", "
                + Runtime.getRuntime().availableProcessors() + " cores, java " + System.getProperty("java.version") + "\"";
    }

    void appendCsv(String file, String header, String row) throws Exception {
        Path p = Path.of(args.getOrDefault("results", "results")).resolve(file);
        Files.createDirectories(p.getParent());
        if (!Files.exists(p)) Files.writeString(p, header + "\n");
        Files.writeString(p, row + "\n", StandardOpenOption.APPEND);
    }

    void appendResult(String file, String text) throws Exception {
        Path p = Path.of(args.getOrDefault("results", "results")).resolve(file);
        Files.createDirectories(p.getParent());
        Files.writeString(p, text, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    @SuppressWarnings("unused")
    private static String readAll(InputStream in) throws Exception {
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            return r.lines().reduce("", (a, b) -> a + b + "\n");
        }
    }
}
