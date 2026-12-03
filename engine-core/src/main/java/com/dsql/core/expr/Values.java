package com.dsql.core.expr;

import com.dsql.core.catalog.DType;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/** Runtime value helpers shared by workers, the coordinator merge and the result comparator. */
public final class Values {
    private Values() {}

    public static Object parseLiteral(String text, DType type) {
        if (text == null) return null;
        return switch (type.kind()) {
            case BOOLEAN -> Boolean.parseBoolean(text);
            case INTEGER, BIGINT -> new BigDecimal(text).longValueExact();
            case DOUBLE -> Double.parseDouble(text);
            case DECIMAL -> new BigDecimal(text).setScale(type.scale(), RoundingMode.HALF_UP);
            case VARCHAR -> text;
        };
    }

    public static Object cast(Object v, DType to) {
        if (v == null) return null;
        return switch (to.kind()) {
            case BOOLEAN -> v instanceof Boolean ? v : Boolean.parseBoolean(v.toString());
            case INTEGER, BIGINT -> {
                if (v instanceof Long) yield v;
                if (v instanceof BigDecimal d) yield d.setScale(0, RoundingMode.DOWN).longValueExact();
                if (v instanceof Double d) yield (long) d.doubleValue();
                if (v instanceof Boolean b) yield b ? 1L : 0L;
                yield new BigDecimal(v.toString().trim()).longValue();
            }
            case DOUBLE -> v instanceof Number n ? n.doubleValue() : Double.parseDouble(v.toString().trim());
            case DECIMAL -> toBigDecimal(v).setScale(to.scale(), RoundingMode.HALF_UP);
            case VARCHAR -> v instanceof BigDecimal d ? d.toPlainString() : v.toString();
        };
    }

    public static BigDecimal toBigDecimal(Object v) {
        if (v instanceof BigDecimal d) return d;
        if (v instanceof Long l) return BigDecimal.valueOf(l);
        if (v instanceof Double d) return BigDecimal.valueOf(d);
        if (v instanceof Number n) return new BigDecimal(n.toString());
        return new BigDecimal(v.toString().trim());
    }

    /** Numeric-aware comparison of two non-null values. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static int compare(Object a, Object b) {
        if (a instanceof Long x && b instanceof Long y) return Long.compare(x, y);
        if (a instanceof Number && b instanceof Number) {
            if (a instanceof Double || b instanceof Double) {
                return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
            }
            return toBigDecimal(a).compareTo(toBigDecimal(b));
        }
        if (a instanceof Comparable ca && a.getClass() == b.getClass()) return ca.compareTo(b);
        return a.toString().compareTo(b.toString());
    }

    public static boolean equal(Object a, Object b) {
        if (a == null || b == null) return a == b;
        if (a instanceof Number && b instanceof Number) return compare(a, b) == 0;
        return Objects.equals(a, b);
    }

    /** Hash consistent with {@link #equal} for join/group keys (numbers normalized). */
    public static int hash(Object v) {
        if (v == null) return 0;
        if (v instanceof Long l) return Long.hashCode(l);
        if (v instanceof BigDecimal d) {
            BigDecimal s = d.stripTrailingZeros();
            if (s.scale() <= 0) {
                try { return Long.hashCode(s.longValueExact()); } catch (ArithmeticException ignored) { }
            }
            return s.hashCode();
        }
        if (v instanceof Double d) {
            if (d == Math.rint(d) && !Double.isInfinite(d)) return Long.hashCode(d.longValue());
            return d.hashCode();
        }
        return v.hashCode();
    }

    /** Row comparator for ORDER BY. nullsFirst is resolved per key. */
    public static Comparator<Object[]> rowComparator(List<SortKey> keys) {
        return (r1, r2) -> {
            for (SortKey k : keys) {
                Object a = r1[k.index()], b = r2[k.index()];

                if (a == null || b == null) {
                    if (a == b) continue;
                    // null placement is absolute, independent of sort direction
                    return (a == null) == k.nullsFirst() ? -1 : 1;
                }
                int c = compare(a, b);
                if (c != 0) return k.descending() ? -c : c;
            }
            return 0;
        };
    }

    public record SortKey(int index, boolean descending, boolean nullsFirst) {}
}
