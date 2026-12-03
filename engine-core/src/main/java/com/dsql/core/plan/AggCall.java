package com.dsql.core.plan;

import com.dsql.core.catalog.DType;
import com.dsql.core.expr.Expr;

/** One aggregate function. {@code arg} is null for COUNT(*). */
public record AggCall(AggKind kind, Expr arg, DType resultType, String name) {}
