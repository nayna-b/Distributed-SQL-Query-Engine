package com.dsql.core.plan;

import com.dsql.core.expr.Expr;

import java.util.List;

/**
 * Inner equi-join of leftTable and rightTable. Keys are column indexes within each table.
 * {@code residual} is any non-equi part of the ON clause, evaluated over the combined row.
 */
public record JoinSpec(List<Integer> leftKeys,
                       List<Integer> rightKeys,
                       Expr residual,
                       JoinStrategy strategy,
                       boolean buildLeft,
                       int buckets,
                       String reason) {}
