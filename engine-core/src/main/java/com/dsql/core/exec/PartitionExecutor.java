package com.dsql.core.exec;

import com.dsql.core.catalog.FileDef;
import com.dsql.core.catalog.RowGroupDef;
import com.dsql.core.catalog.TableDef;
import com.dsql.core.expr.CompiledExpr;
import com.dsql.core.expr.Expr;
import com.dsql.core.expr.ExprCompiler;
import com.dsql.core.expr.Values;
import com.dsql.core.io.ParquetScanner;
import com.dsql.core.io.RowReader;
import com.dsql.core.io.RowWriter;
import com.dsql.core.plan.AggCall;
import com.dsql.core.plan.AggKind;
import com.dsql.core.plan.JoinSpec;
import com.dsql.core.plan.QueryPlan;
import com.dsql.core.plan.TaskSpec;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Executes one task attempt and writes its output into a directory owned by that attempt.
 * Output is written to a temp directory and atomically renamed, so a directory that exists is complete.
 * Different attempts write different directories, so a late attempt can never overwrite a newer one.
 */
public final class PartitionExecutor {

    public static final String PART_FILE = "part.bin";
    private static final int CHECKPOINT_EVERY = 8192;

    private final ExecContext ctx;

    public PartitionExecutor(ExecContext ctx) {
        this.ctx = ctx;
    }

    public TaskMetrics execute(QueryPlan plan, TaskSpec spec, String outputRef) throws IOException {
        long start = System.nanoTime();
        TaskMetrics m = new TaskMetrics();
        Path finalDir = ctx.workRoot().resolve(outputRef);
        Path tmp = finalDir.resolveSibling(finalDir.getFileName() + ".tmp-" + UUID.randomUUID());
        Files.createDirectories(tmp);
        try {
            switch (spec.kind()) {
                case SCAN -> runScan(plan, spec, tmp, m);
                case SHUFFLE -> runShuffle(plan, spec, tmp, m);
                case JOIN -> runJoin(plan, spec, tmp, m);
            }
            try (var files = Files.list(tmp)) {
                m.bytesWritten = files.mapToLong(p -> p.toFile().length()).sum();
            }
            Files.move(tmp, finalDir, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException | RuntimeException e) {
            deleteQuietly(tmp);
            throw e;
        }
        m.sampleHeap();
        m.elapsedMs = (System.nanoTime() - start) / 1_000_000;
        return m;
    }

    // ------------------------------------------------------------------ SCAN (optionally broadcast join)

    private void runScan(QueryPlan plan, TaskSpec spec, Path out, TaskMetrics m) throws IOException {
        Sink sink = new Sink(plan, m);
        TableDef table = table(spec.table());
        boolean isLeft = spec.table().equalsIgnoreCase(plan.leftTable());
        List<Integer> needed = isLeft ? plan.leftColumnsNeeded() : plan.rightColumnsNeeded();
        Consumer<Object[]> rowConsumer;

        if (plan.join() == null) {
            rowConsumer = sink::accept;
        } else {
            JoinSpec j = plan.join();
            // build side is the table that is NOT being scanned by this task
            BroadcastTable bt = broadcastTable(plan, m);
            List<Integer> probeKeys = isLeft ? j.leftKeys() : j.rightKeys();
            rowConsumer = probeRow -> {
                List<Object[]> matches = bt.rows.get(key(probeRow, probeKeys));
                if (matches == null) return;
                for (Object[] buildRow : matches) {
                    m.rowsJoined++;
                    sink.accept(isLeft ? concat(probeRow, buildRow) : concat(buildRow, probeRow));
                }
            };
        }
        long t0 = System.nanoTime();
        scanRowGroup(table, spec.file(), spec.rowGroup(), needed, rowConsumer, m);
        m.computeMs = (System.nanoTime() - t0) / 1_000_000 - m.readMs;
        long t1 = System.nanoTime();
        sink.writeTo(out.resolve(PART_FILE));
        m.writeMs = (System.nanoTime() - t1) / 1_000_000;
    }

    private record BroadcastTable(Map<GroupKey, List<Object[]>> rows, long bytes) {}

    private BroadcastTable broadcastTable(QueryPlan plan, TaskMetrics m) throws IOException {
        JoinSpec j = plan.join();
        String buildName = j.buildLeft() ? plan.leftTable() : plan.rightTable();
        String cacheKey = "broadcast:" + plan.sql() + ":" + buildName;
        Object cached = ctx.broadcastCache() == null ? null : ctx.broadcastCache().get(cacheKey);
        if (cached instanceof BroadcastTable bt) return bt;

        TableDef build = table(buildName);
        List<Integer> keys = j.buildLeft() ? j.leftKeys() : j.rightKeys();
        List<Integer> needed = j.buildLeft() ? plan.leftColumnsNeeded() : plan.rightColumnsNeeded();
        Map<GroupKey, List<Object[]>> map = new HashMap<>();
        TaskMetrics tmp = new TaskMetrics();
        for (FileDef f : build.files()) {
            for (RowGroupDef rg : f.rowGroups()) {
                scanRowGroup(build, f.path(), rg.index(), needed, row -> {
                    GroupKey k = key(row, keys);
                    if (!k.hasNull()) map.computeIfAbsent(k, x -> new ArrayList<>(1)).add(row);
                }, tmp);
            }
        }
        BroadcastTable bt = new BroadcastTable(map, tmp.bytesRead);
        m.broadcastBytes += tmp.bytesRead;
        m.bytesRead += tmp.bytesRead;
        m.sampleHeap();
        if (ctx.broadcastCache() != null) ctx.broadcastCache().put(cacheKey, bt);
        return bt;
    }

    // ------------------------------------------------------------------ SHUFFLE

    public static String bucketFile(int bucket) {
        return String.format("bucket-%03d.bin", bucket);
    }

    private void runShuffle(QueryPlan plan, TaskSpec spec, Path out, TaskMetrics m) throws IOException {
        JoinSpec j = plan.join();
        boolean left = "LEFT".equals(spec.side());
        TableDef table = table(spec.table());
        List<Integer> keys = left ? j.leftKeys() : j.rightKeys();
        List<Integer> needed = left ? plan.leftColumnsNeeded() : plan.rightColumnsNeeded();
        int width = table.columns().size();
        RowWriter[] writers = new RowWriter[j.buckets()];
        for (int b = 0; b < writers.length; b++) writers[b] = new RowWriter(out.resolve(bucketFile(b)), width);
        long t0 = System.nanoTime();
        try {
            scanRowGroup(table, spec.file(), spec.rowGroup(), needed, row -> {
                GroupKey k = key(row, keys);
                if (k.hasNull()) return; // NULL never matches in an inner join
                int b = bucketOf(k, writers.length);
                try {
                    writers[b].write(row);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                m.rowsOutput++;
            }, m);
        } finally {
            for (RowWriter w : writers) w.close();
        }
        m.computeMs = (System.nanoTime() - t0) / 1_000_000 - m.readMs;
    }

    public static int bucketOf(GroupKey k, int buckets) {
        int h = k.hashCode();
        h ^= (h >>> 16);
        h *= 0x85ebca6b;
        h ^= (h >>> 13);
        return Math.floorMod(h, buckets);
    }

    // ------------------------------------------------------------------ JOIN (one bucket)

    private void runJoin(QueryPlan plan, TaskSpec spec, Path out, TaskMetrics m) throws IOException {
        JoinSpec j = plan.join();
        String file = bucketFile(spec.bucket());
        List<Path> leftFiles = spec.leftInputs().stream().map(r -> ctx.workRoot().resolve(r).resolve(file)).toList();
        List<Path> rightFiles = spec.rightInputs().stream().map(r -> ctx.workRoot().resolve(r).resolve(file)).toList();
        long leftBytes = leftFiles.stream().mapToLong(p -> p.toFile().length()).sum();
        long rightBytes = rightFiles.stream().mapToLong(p -> p.toFile().length()).sum();
        boolean buildLeft = leftBytes <= rightBytes;
        m.shuffleBytesRead = leftBytes + rightBytes;
        m.bytesRead = m.shuffleBytesRead;

        long t0 = System.nanoTime();
        Map<GroupKey, List<Object[]>> hash = new HashMap<>();
        List<Integer> buildKeys = buildLeft ? j.leftKeys() : j.rightKeys();
        for (Path p : buildLeft ? leftFiles : rightFiles) {
            RowReader.forEach(p, row -> hash.computeIfAbsent(key(row, buildKeys), x -> new ArrayList<>(1)).add(row));
        }
        m.sampleHeap();
        Sink sink = new Sink(plan, m);
        List<Integer> probeKeys = buildLeft ? j.rightKeys() : j.leftKeys();
        long[] counter = {0};
        for (Path p : buildLeft ? rightFiles : leftFiles) {
            RowReader.forEach(p, row -> {
                m.rowsScanned++;
                if (++counter[0] % CHECKPOINT_EVERY == 0) checkpoint(m);
                List<Object[]> matches = hash.get(key(row, probeKeys));
                if (matches == null) return;
                for (Object[] b : matches) {
                    m.rowsJoined++;
                    sink.accept(buildLeft ? concat(b, row) : concat(row, b));
                }
            });
        }
        m.computeMs = (System.nanoTime() - t0) / 1_000_000;
        long t1 = System.nanoTime();
        sink.writeTo(out.resolve(PART_FILE));
        m.writeMs = (System.nanoTime() - t1) / 1_000_000;
    }

    // ------------------------------------------------------------------ helpers

    private void scanRowGroup(TableDef table, String file, int rowGroup, List<Integer> needed,
                              Consumer<Object[]> consumer, TaskMetrics m) throws IOException {
        long t0 = System.nanoTime();
        long[] counter = {0};
        long[] consumeNanos = {0};
        ParquetScanner.ScanStats s = ParquetScanner.scan(ctx.datasetRoot().resolve(file), rowGroup, table, needed, row -> {
            if (++counter[0] % CHECKPOINT_EVERY == 0) checkpoint(m);
            long c0 = System.nanoTime();
            consumer.accept(row);
            consumeNanos[0] += System.nanoTime() - c0;
        });
        m.rowsScanned += s.rows();
        m.bytesRead += s.bytesRead();
        m.readMs += (System.nanoTime() - t0 - consumeNanos[0]) / 1_000_000;
        checkpoint(m);
    }

    private void checkpoint(TaskMetrics m) {
        m.sampleHeap();
        if (ctx.checkpoint() != null) ctx.checkpoint().run();
    }

    private TableDef table(String name) {
        return ctx.manifest().table(name).orElseThrow(() -> new IllegalStateException("Unknown table " + name));
    }

    static GroupKey key(Object[] row, List<Integer> cols) {
        Object[] k = new Object[cols.size()];
        for (int i = 0; i < k.length; i++) k[i] = row[cols.get(i)];
        return new GroupKey(k);
    }

    private static Object[] concat(Object[] l, Object[] r) {
        Object[] out = new Object[l.length + r.length];
        System.arraycopy(l, 0, out, 0, l.length);
        System.arraycopy(r, 0, out, l.length, r.length);
        return out;
    }

    static void deleteQuietly(Path p) {
        try {
            if (!Files.exists(p)) return;
            try (var walk = Files.walk(p)) {
                walk.sorted(Comparator.reverseOrder()).forEach(x -> x.toFile().delete());
            }
        } catch (IOException ignored) {
        }
    }

    /** Filter -> partial aggregate or projection (with optional local top-N). */
    static final class Sink {
        private final CompiledExpr filter;
        private final TaskMetrics m;
        private final List<AggCall> aggs;
        private final CompiledExpr[] groupExprs;
        private final CompiledExpr[] aggArgs;
        private final Map<GroupKey, Object[]> groups;
        private final CompiledExpr[] projections;
        private final List<Object[]> rows;
        private final PriorityQueue<Object[]> topN;
        private final long limit;

        Sink(QueryPlan plan, TaskMetrics m) {
            this.m = m;
            Expr f = plan.filter();
            if (plan.join() != null && plan.join().residual() != null) {
                f = f == null ? plan.join().residual()
                        : new Expr.Call("AND", List.of(plan.join().residual(), f), com.dsql.core.catalog.DType.BOOLEAN);
            }
            this.filter = f == null ? null : ExprCompiler.compile(f);
            if (plan.aggregate() != null) {
                aggs = plan.aggregate().aggs();
                groupExprs = plan.aggregate().groupExprs().stream().map(ExprCompiler::compile).toArray(CompiledExpr[]::new);
                aggArgs = aggs.stream().map(a -> a.arg() == null ? null : ExprCompiler.compile(a.arg())).toArray(CompiledExpr[]::new);
                groups = new HashMap<>();
                projections = null;
                rows = null;
                topN = null;
                limit = 0;
            } else {
                aggs = null;
                groupExprs = null;
                aggArgs = null;
                groups = null;
                projections = plan.projections().stream().map(ExprCompiler::compile).toArray(CompiledExpr[]::new);
                if (plan.localLimit() != null) {
                    limit = plan.localLimit();
                    // max-heap on the sort order: the head is the worst row we are keeping
                    topN = new PriorityQueue<>(Values.rowComparator(plan.localSort()).reversed());
                    rows = null;
                } else {
                    limit = 0;
                    topN = null;
                    rows = new ArrayList<>();
                }
            }
        }

        void accept(Object[] row) {
            if (filter != null && !ExprCompiler.isTrue(filter.eval(row))) return;
            m.rowsAfterFilter++;
            if (groups != null) {
                Object[] k = new Object[groupExprs.length];
                for (int i = 0; i < k.length; i++) k[i] = groupExprs[i].eval(row);
                Object[] state = groups.computeIfAbsent(new GroupKey(k), x -> Accumulators.init(aggs));
                Object[] args = new Object[aggArgs.length];
                for (int i = 0; i < args.length; i++) args[i] = aggArgs[i] == null ? null : aggArgs[i].eval(row);
                Accumulators.update(aggs, state, args);
            } else {
                Object[] out = new Object[projections.length];
                for (int i = 0; i < out.length; i++) out[i] = projections[i].eval(row);
                if (topN != null) {
                    if (limit == 0) return;
                    topN.add(out);
                    if (topN.size() > limit) topN.poll();
                } else {
                    rows.add(out);
                }
            }
        }

        void writeTo(Path file) throws IOException {
            if (groups != null) {
                int g = groupExprs.length;
                int width = g + Accumulators.stateWidth(aggs);
                Map<Integer, Object> sums = new HashMap<>();
                try (RowWriter w = new RowWriter(file, width)) {
                    for (Map.Entry<GroupKey, Object[]> e : groups.entrySet()) {
                        Object[] row = new Object[width];
                        System.arraycopy(e.getKey().values, 0, row, 0, g);
                        System.arraycopy(e.getValue(), 0, row, g, e.getValue().length);
                        w.write(row);
                        int o = 0;
                        for (int i = 0; i < aggs.size(); i++) {
                            AggKind k = aggs.get(i).kind();
                            if (k != AggKind.MIN && k != AggKind.MAX && e.getValue()[o] != null) {
                                sums.merge(i, e.getValue()[o], Accumulators::add);
                            }
                            o += k.stateWidth();
                        }
                    }
                    m.rowsOutput = w.rows();
                }
                StringBuilder sb = new StringBuilder("groups=").append(groups.size());
                for (int i = 0; i < aggs.size(); i++) {
                    AggKind k = aggs.get(i).kind();
                    if (k == AggKind.MIN || k == AggKind.MAX || k == AggKind.AVG) continue;
                    Object v = sums.getOrDefault(i, k == AggKind.COUNT || k == AggKind.COUNT_STAR ? 0L : null);
                    sb.append(' ').append(aggs.get(i).name() == null ? k.name().toLowerCase() : aggs.get(i).name())
                            .append('=').append(v instanceof BigDecimal d ? d.toPlainString() : v);
                }
                m.summary = sb.toString();
            } else {
                List<Object[]> out = topN != null ? new ArrayList<>(topN) : rows;
                try (RowWriter w = new RowWriter(file, projections.length)) {
                    for (Object[] r : out) w.write(r);
                    m.rowsOutput = w.rows();
                }
                m.summary = "rows=" + out.size();
            }
        }
    }
}
