package com.dsql.core.expr;

@FunctionalInterface
public interface CompiledExpr {
    Object eval(Object[] row);
}
