package com.dsql.core.exec;

import com.dsql.core.expr.CompiledExpr;
import com.dsql.core.expr.ExprCompiler;
import com.dsql.core.expr.Values;
import com.dsql.core.io.RowReader;
import com.dsql.core.plan.AggCall;
import com.dsql.core.plan.PostOp;
import com.dsql.core.plan.QueryPlan;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Coordinator-side merge. Reads one accepted partial per partition, combines partial aggregates by key,
 * then applies the operations that need the global view (HAVING, ORDER BY, LIMIT).
 */
public final class ResultMerger {
    private ResultMerger() {}

    public record Stats(long partialRows, long mergedGroups, long mergeMs) {}

    public record Merged(QueryResult result, Stats stats) {}

    public static Merged merge(QueryPlan plan, List<Path> partialFiles) throws IOException {
        long t0 = System.nanoTime();
        long[] partialRows = {0};
        List<Object[]> rows;
        if (plan.aggregate() != null) {
            List<AggCall> aggs = plan.aggregate().aggs();
            int g = plan.aggregate().groupExprs().size();
            Map<GroupKey, Object[]> merged = new LinkedHashMap<>();
            for (Path p : partialFiles) {
                RowReader.forEach(p, row -> {
                    partialRows[0]++;
                    Object[] k = new Object[g];
                    System.arraycopy(row, 0, k, 0, g);
                    Object[] state = merged.computeIfAbsent(new GroupKey(k), x -> Accumulators.init(aggs));
                    Accumulators.merge(aggs, state, row, g);
                });
            }
            // A global aggregate (no GROUP BY) returns exactly one row even over empty input.
            if (g == 0 && merged.isEmpty()) merged.put(new GroupKey(new Object[0]), Accumulators.init(aggs));
            rows = new ArrayList<>(merged.size());
            for (Map.Entry<GroupKey, Object[]> e : merged.entrySet()) {
                Object[] fin = Accumulators.finish(aggs, e.getValue());
                Object[] out = new Object[g + fin.length];
                System.arraycopy(e.getKey().values, 0, out, 0, g);
                System.arraycopy(fin, 0, out, g, fin.length);
                rows.add(out);
            }
        } else {
            List<Object[]> collected = new ArrayList<>();
            for (Path p : partialFiles) {
                RowReader.forEach(p, r -> { partialRows[0]++; collected.add(r); });
            }
            rows = collected;
        }
        long groups = rows.size();
        rows = applyPostOps(plan.postOps(), rows);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        return new Merged(QueryResult.of(plan.outputNames(), plan.outputTypes(), rows), new Stats(partialRows[0], groups, ms));
    }

    public static List<Object[]> applyPostOps(List<PostOp> ops, List<Object[]> rows) {
        for (PostOp op : ops) {
            if (op instanceof PostOp.Filter f) {
                    CompiledExpr c = ExprCompiler.compile(f.condition());
                    rows = rows.stream().filter(r -> ExprCompiler.isTrue(c.eval(r))).toList();
            } else if (op instanceof PostOp.Project p) {
                    CompiledExpr[] cs = p.exprs().stream().map(ExprCompiler::compile).toArray(CompiledExpr[]::new);
                    List<Object[]> out = new ArrayList<>(rows.size());
                    for (Object[] r : rows) {
                        Object[] o = new Object[cs.length];
                        for (int i = 0; i < cs.length; i++) o[i] = cs[i].eval(r);
                        out.add(o);
                    }
                    rows = out;
            } else if (op instanceof PostOp.Sort s) {
                    List<Object[]> sorted = new ArrayList<>(rows);
                    if (!s.keys().isEmpty()) sorted.sort(Values.rowComparator(s.keys()));
                    int from = (int) Math.min(s.offset(), sorted.size());
                    int to = s.fetch() == null ? sorted.size() : (int) Math.min(sorted.size(), from + s.fetch());
                    rows = new ArrayList<>(sorted.subList(from, to));
            }
        }
        return rows;
    }
}
