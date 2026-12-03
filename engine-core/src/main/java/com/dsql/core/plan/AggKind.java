package com.dsql.core.plan;

public enum AggKind {
    COUNT_STAR, COUNT, SUM, SUM0, MIN, MAX, AVG;

    /** Number of state slots one partial accumulator occupies (AVG keeps sum and count). */
    public int stateWidth() {
        return this == AVG ? 2 : 1;
    }
}
