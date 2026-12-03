package com.dsql.core.plan;

public enum TaskKind {
    /** Scan one row group (with optional broadcast join) and produce a final-stage partial result. */
    SCAN,
    /** Scan one row group of one join side and hash-partition its rows into bucket files. */
    SHUFFLE,
    /** Join one bucket from both sides and produce a final-stage partial result. */
    JOIN
}
