package com.dsql.core.plan;

import com.dsql.core.expr.Expr;
import com.dsql.core.expr.Values;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.List;

/**
 * Operations that need a global view of the data, so they run on the coordinator after the merge:
 * HAVING filters, final projections, ORDER BY and LIMIT.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "op")
@JsonSubTypes({
        @JsonSubTypes.Type(value = PostOp.Filter.class, name = "filter"),
        @JsonSubTypes.Type(value = PostOp.Project.class, name = "project"),
        @JsonSubTypes.Type(value = PostOp.Sort.class, name = "sort")
})
public sealed interface PostOp permits PostOp.Filter, PostOp.Project, PostOp.Sort {
    record Filter(Expr condition) implements PostOp {}
    record Project(List<Expr> exprs) implements PostOp {}
    record Sort(List<Values.SortKey> keys, long offset, Long fetch) implements PostOp {}
}
