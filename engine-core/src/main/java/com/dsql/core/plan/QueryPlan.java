package com.dsql.core.plan;

import com.dsql.core.catalog.DType;
import com.dsql.core.expr.Expr;
import com.dsql.core.expr.Values;

import java.util.List;

/**
 * The physical plan shipped to every worker.
 *
 * <p>Worker side (per partition): scan leftTable [join rightTable] -> filter -> either partial aggregate
 * (aggregate != null) or project (projections), optionally with a local top-N for plain row queries.
 * <p>Coordinator side: merge partials -> postOps (HAVING, projection, ORDER BY, LIMIT).
 *
 * <p>Rows are laid out as [all left table columns..., all right table columns...].
 */
public record QueryPlan(
        String sql,
        String leftTable,
        String rightTable,
        int leftWidth,
        int rightWidth,
        List<Integer> leftColumnsNeeded,
        List<Integer> rightColumnsNeeded,
        JoinSpec join,
        Expr filter,
        AggSpec aggregate,
        List<Expr> projections,
        List<Values.SortKey> localSort,
        Long localLimit,
        List<PostOp> postOps,
        List<String> outputNames,
        List<DType> outputTypes,
        String logicalPlan) {

    public boolean hasJoin() {
        return join != null;
    }

    public boolean usesPartitionedJoin() {
        return join != null && join.strategy() == JoinStrategy.PARTITIONED;
    }

    /** The table whose row groups become the scan tasks (for a broadcast join, the big side). */
    public String probeTable() {
        if (join != null && join.strategy() == JoinStrategy.BROADCAST && join.buildLeft()) return rightTable;
        return leftTable;
    }
}
