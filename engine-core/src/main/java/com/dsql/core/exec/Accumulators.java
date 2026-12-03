package com.dsql.core.exec;

import com.dsql.core.catalog.DType;
import com.dsql.core.expr.Values;
import com.dsql.core.plan.AggCall;
import com.dsql.core.plan.AggKind;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

/**
 * Partial-aggregate state. Every aggregate is decomposable: COUNT and SUM add, MIN/MAX compare,
 * AVG keeps (sum, count) and only divides after the global merge. Sums stay exact (Long / BigDecimal).
 */
public final class Accumulators {
    private Accumulators() {}

    public static int stateWidth(List<AggCall> aggs) {
        return aggs.stream().mapToInt(a -> a.kind().stateWidth()).sum();
    }

    public static Object[] init(List<AggCall> aggs) {
        Object[] s = new Object[stateWidth(aggs)];
        int o = 0;
        for (AggCall a : aggs) {
            switch (a.kind()) {
                case COUNT_STAR, COUNT -> s[o] = 0L;
                case AVG -> s[o + 1] = 0L;
                default -> { }
            }
            o += a.kind().stateWidth();
        }
        return s;
    }

    /** Folds one input row's argument values into the state. */
    public static void update(List<AggCall> aggs, Object[] state, Object[] args) {
        int o = 0;
        for (int i = 0; i < aggs.size(); i++) {
            AggKind k = aggs.get(i).kind();
            Object v = args[i];
            switch (k) {
                case COUNT_STAR -> state[o] = (Long) state[o] + 1;
                case COUNT -> { if (v != null) state[o] = (Long) state[o] + 1; }
                case SUM, SUM0 -> { if (v != null) state[o] = add(state[o], v); }
                case MIN -> { if (v != null && (state[o] == null || Values.compare(v, state[o]) < 0)) state[o] = v; }
                case MAX -> { if (v != null && (state[o] == null || Values.compare(v, state[o]) > 0)) state[o] = v; }
                case AVG -> {
                    if (v != null) {
                        state[o] = add(state[o], v);
                        state[o + 1] = (Long) state[o + 1] + 1;
                    }
                }
            }
            o += k.stateWidth();
        }
    }

    /** Merges partial state {@code other} into {@code into}. Associative and commutative. */
    public static void merge(List<AggCall> aggs, Object[] into, Object[] other, int offset) {
        int o = 0;
        for (AggCall a : aggs) {
            AggKind k = a.kind();
            Object v = other[offset + o];
            switch (k) {
                case COUNT_STAR, COUNT -> into[o] = (Long) into[o] + (Long) v;
                case SUM, SUM0 -> { if (v != null) into[o] = add(into[o], v); }
                case MIN -> { if (v != null && (into[o] == null || Values.compare(v, into[o]) < 0)) into[o] = v; }
                case MAX -> { if (v != null && (into[o] == null || Values.compare(v, into[o]) > 0)) into[o] = v; }
                case AVG -> {
                    if (v != null) into[o] = add(into[o], v);
                    into[o + 1] = (Long) into[o + 1] + (Long) other[offset + o + 1];
                }
            }
            o += k.stateWidth();
        }
    }

    public static Object[] finish(List<AggCall> aggs, Object[] state) {
        Object[] out = new Object[aggs.size()];
        int o = 0;
        for (int i = 0; i < aggs.size(); i++) {
            AggCall a = aggs.get(i);
            DType t = a.resultType();
            out[i] = switch (a.kind()) {
                case COUNT_STAR, COUNT -> state[o];
                case SUM -> state[o] == null ? null : Values.cast(state[o], t);
                case SUM0 -> state[o] == null ? Values.cast(0L, t) : Values.cast(state[o], t);
                case MIN, MAX -> state[o];
                case AVG -> {
                    long n = (Long) state[o + 1];
                    if (n == 0 || state[o] == null) yield null;
                    if (t.kind() == DType.Kind.DOUBLE) yield ((Number) state[o]).doubleValue() / n;
                    yield Values.toBigDecimal(state[o]).divide(BigDecimal.valueOf(n), t.scale(), RoundingMode.HALF_UP);
                }
            };
            o += a.kind().stateWidth();
        }
        return out;
    }

    static Object add(Object acc, Object v) {
        if (acc == null) return v;
        if (acc instanceof Long a && v instanceof Long b) return Math.addExact(a, b);
        if (acc instanceof Double || v instanceof Double) return ((Number) acc).doubleValue() + ((Number) v).doubleValue();
        return Values.toBigDecimal(acc).add(Values.toBigDecimal(v));
    }
}
