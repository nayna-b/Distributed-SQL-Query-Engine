package com.dsql.core.plan;

public enum JoinStrategy {
    /** Planner picks BROADCAST when the smaller side fits the configured memory budget. */
    AUTO,
    /** Every scan task loads the small table into a local hash map. */
    BROADCAST,
    /** Both sides are hash-partitioned by the join key into buckets, then each bucket is joined. */
    PARTITIONED
}
