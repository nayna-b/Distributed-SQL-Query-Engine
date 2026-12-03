package com.dsql.core.plan;

import com.dsql.core.expr.Expr;

import java.util.List;

/** GROUP BY keys and aggregates, both evaluated over the (joined) input row on workers. */
public record AggSpec(List<Expr> groupExprs, List<AggCall> aggs) {}
