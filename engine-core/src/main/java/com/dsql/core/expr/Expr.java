package com.dsql.core.expr;

import com.dsql.core.catalog.DType;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.List;

/**
 * Serializable scalar expression. The coordinator translates Calcite RexNodes into this form and ships
 * it to workers inside the task plan; {@link ExprCompiler} turns it into an evaluator.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "k")
@JsonSubTypes({
        @JsonSubTypes.Type(value = Expr.Col.class, name = "col"),
        @JsonSubTypes.Type(value = Expr.Lit.class, name = "lit"),
        @JsonSubTypes.Type(value = Expr.Call.class, name = "call")
})
public sealed interface Expr permits Expr.Col, Expr.Lit, Expr.Call {

    DType type();

    /** Reference to a field of the input row. */
    record Col(int index, DType type) implements Expr {
        @Override public String toString() { return "$" + index; }
    }

    /** Literal; the value is carried as text (null text = SQL NULL) so decimals survive JSON exactly. */
    record Lit(String text, DType type) implements Expr {
        @Override public String toString() { return text == null ? "NULL" : text; }
    }

    /** Operator call. See {@link ExprCompiler} for the supported operator names. */
    record Call(String op, List<Expr> args, DType type) implements Expr {
        @Override public String toString() { return op + args; }
    }

    static void collectColumns(Expr e, java.util.Set<Integer> out) {
        if (e instanceof Col c) out.add(c.index());
        else if (e instanceof Call c) c.args().forEach(a -> collectColumns(a, out));
    }
}
