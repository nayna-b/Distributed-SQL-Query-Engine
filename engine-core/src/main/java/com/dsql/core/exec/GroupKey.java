package com.dsql.core.exec;

import com.dsql.core.expr.Values;

import java.util.Arrays;

/** Hash-map key over SQL values; NULLs group together, as GROUP BY requires. */
public final class GroupKey {
    final Object[] values;
    private final int hash;

    public GroupKey(Object[] values) {
        this.values = values;
        int h = 1;
        for (Object v : values) h = 31 * h + Values.hash(v);
        this.hash = h;
    }

    public boolean hasNull() {
        for (Object v : values) if (v == null) return true;
        return false;
    }

    @Override public int hashCode() { return hash; }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof GroupKey k) || k.values.length != values.length) return false;
        for (int i = 0; i < values.length; i++) if (!Values.equal(values[i], k.values[i])) return false;
        return true;
    }

    @Override public String toString() { return Arrays.toString(values); }
}
