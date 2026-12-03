package com.dsql.core.plan;

import com.dsql.core.catalog.DType;
import com.dsql.core.catalog.Manifest;
import com.dsql.core.catalog.TableDef;
import com.dsql.core.expr.Expr;
import com.dsql.core.expr.Values;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.ValidationException;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Calcite supplies parsing, name/type validation and the relational algebra; this class translates that
 * algebra into the stages our distributed executor understands, and decides what may run in parallel.
 *
 * <p>Supported shape (bottom-up): TableScan | INNER equi-Join(TableScan, TableScan)
 * -> Filter/Project* -> [Aggregate] -> (Filter | Project | Sort)*.
 * Anything else is rejected with a message naming the unsupported feature.
 */
public final class SqlPlanner {

    private final Manifest manifest;
    private final FrameworkConfig config;

    public SqlPlanner(Manifest manifest) {
        this.manifest = manifest;
        SchemaPlus root = Frameworks.createRootSchema(false);
        SchemaPlus ds = root.add("ds", new CatalogSchema(manifest));
        this.config = Frameworks.newConfigBuilder()
                .defaultSchema(ds)
                .parserConfig(SqlParser.config()
                        .withUnquotedCasing(Casing.TO_LOWER)
                        .withQuotedCasing(Casing.UNCHANGED)
                        .withCaseSensitive(false))
                .build();
    }

    public record Options(JoinStrategy joinStrategy, long broadcastThresholdBytes, int shuffleBuckets) {
        public static Options defaults() {
            return new Options(JoinStrategy.AUTO, 64L * 1024 * 1024, 8);
        }
    }

    public QueryPlan plan(String sql, Options options) {
        String cleaned = sql.trim();
        while (cleaned.endsWith(";")) cleaned = cleaned.substring(0, cleaned.length() - 1).trim();
        Planner planner = Frameworks.getPlanner(config);
        RelNode rel;
        try {
            SqlNode parsed = planner.parse(cleaned);
            SqlNode validated = planner.validate(parsed);
            RelRoot root = planner.rel(validated);
            rel = root.project();
        } catch (SqlParseException e) {
            throw new PlanningException("Syntax error: " + firstLine(e.getMessage()), e);
        } catch (ValidationException e) {
            Throwable c = e.getCause() != null ? e.getCause() : e;
            throw new PlanningException("Validation error: " + firstLine(c.getMessage()), e);
        } catch (Exception e) {
            throw new PlanningException("Could not plan query: " + firstLine(e.getMessage()), e);
        } finally {
            planner.close();
        }
        Translator t = new Translator(rel.getCluster().getRexBuilder(), options);
        t.visit(rel);
        return t.build(cleaned, RelOptUtil.toString(rel), rel.getRowType().getFieldNames());
    }

    private static String firstLine(String s) {
        if (s == null) return "unknown error";
        int i = s.indexOf('\n');
        return i < 0 ? s : s.substring(0, i);
    }

    static DType toDType(RelDataType t) {
        return switch (t.getSqlTypeName()) {
            case BOOLEAN -> DType.BOOLEAN;
            case TINYINT, SMALLINT, INTEGER -> DType.INTEGER;
            case BIGINT -> DType.BIGINT;
            case FLOAT, REAL, DOUBLE -> DType.DOUBLE;
            case DECIMAL -> DType.decimal(t.getPrecision(), t.getScale());
            case CHAR, VARCHAR, NULL -> DType.VARCHAR;
            default -> throw new PlanningException("Unsupported SQL type: " + t.getSqlTypeName());
        };
    }

    /** Walks the Calcite tree bottom-up, building the worker pipeline and the coordinator post-ops. */
    private final class Translator {
        private final RexBuilder rexBuilder;
        private final Options options;

        String leftTable, rightTable;
        int leftWidth, rightWidth;
        JoinSpec join;
        final List<Expr> filters = new ArrayList<>();
        AggSpec aggregate;
        List<Expr> projections;
        List<Values.SortKey> localSort;
        Long localLimit;
        final List<PostOp> postOps = new ArrayList<>();

        /** scan phase: exprs over the base row. post phase: identity over the previous op's output. */
        List<Expr> current;
        boolean postPhase;

        Translator(RexBuilder rexBuilder, Options options) {
            this.rexBuilder = rexBuilder;
            this.options = options;
        }

        void visit(RelNode node) {
            if (node instanceof TableScan scan) {
                TableDef t = table(scan);
                leftTable = t.name();
                leftWidth = t.columns().size();
                current = baseColumns(t, 0);
                return;
            }
            if (node instanceof Join j) {
                visitJoin(j);
                return;
            }
            if (node.getInputs().size() != 1) {
                throw unsupported(node);
            }
            visit(node.getInput(0));

            if (node instanceof Filter f) {
                Expr cond = rex(f.getCondition());
                if (!postPhase) filters.add(cond);
                else postOps.add(new PostOp.Filter(cond));
            } else if (node instanceof Project p) {
                List<Expr> exprs = p.getProjects().stream().map(this::rex).toList();
                if (!postPhase) {
                    current = exprs;
                } else {
                    postOps.add(new PostOp.Project(exprs));
                    current = identity(exprs.stream().map(Expr::type).toList());
                }
            } else if (node instanceof Aggregate a) {
                visitAggregate(a);
            } else if (node instanceof Sort s) {
                visitSort(s);
            } else {
                throw unsupported(node);
            }
        }

        private void visitJoin(Join j) {
            if (j.getJoinType() != JoinRelType.INNER) {
                throw new PlanningException("Only INNER joins are supported (got " + j.getJoinType() + " JOIN)");
            }
            if (!(j.getLeft() instanceof TableScan ls) || !(j.getRight() instanceof TableScan rs)) {
                throw new PlanningException("Joins are supported between two base tables (no nested joins or subqueries yet)");
            }
            TableDef l = table(ls), r = table(rs);
            leftTable = l.name();
            rightTable = r.name();
            leftWidth = l.columns().size();
            rightWidth = r.columns().size();
            current = new ArrayList<>(baseColumns(l, 0));
            current.addAll(baseColumns(r, leftWidth));

            List<Integer> lk = new ArrayList<>(), rk = new ArrayList<>();
            List<Expr> residual = new ArrayList<>();
            for (RexNode c : RelOptUtil.conjunctions(j.getCondition())) {
                if (c.getKind() == SqlKind.EQUALS) {
                    RexCall call = (RexCall) c;
                    Integer a = inputRef(call.getOperands().get(0)), b = inputRef(call.getOperands().get(1));
                    if (a != null && b != null) {
                        if (a < leftWidth && b >= leftWidth) { lk.add(a); rk.add(b - leftWidth); continue; }
                        if (b < leftWidth && a >= leftWidth) { lk.add(b); rk.add(a - leftWidth); continue; }
                    }
                }
                residual.add(rex(c));
            }
            if (lk.isEmpty()) {
                throw new PlanningException("Join needs at least one equality condition between the two tables (cross joins are not supported)");
            }
            Expr residualExpr = residual.isEmpty() ? null
                    : residual.size() == 1 ? residual.get(0) : new Expr.Call("AND", residual, DType.BOOLEAN);

            boolean buildLeft = l.totalBytes() < r.totalBytes();
            long smaller = Math.min(l.totalBytes(), r.totalBytes());
            JoinStrategy strategy;
            String reason;
            switch (options.joinStrategy()) {
                case BROADCAST -> { strategy = JoinStrategy.BROADCAST; reason = "forced by request"; }
                case PARTITIONED -> { strategy = JoinStrategy.PARTITIONED; reason = "forced by request"; }
                default -> {
                    if (smaller <= options.broadcastThresholdBytes()) {
                        strategy = JoinStrategy.BROADCAST;
                        reason = "smaller side " + (buildLeft ? l.name() : r.name()) + " is " + smaller
                                + " bytes <= broadcast budget " + options.broadcastThresholdBytes();
                    } else {
                        strategy = JoinStrategy.PARTITIONED;
                        reason = "smaller side is " + smaller + " bytes > broadcast budget "
                                + options.broadcastThresholdBytes();
                    }
                }
            }
            join = new JoinSpec(lk, rk, residualExpr, strategy, buildLeft, options.shuffleBuckets(), reason);
        }

        private Integer inputRef(RexNode n) {
            if (n instanceof RexInputRef ref) return ref.getIndex();
            if (n.getKind() == SqlKind.CAST && ((RexCall) n).getOperands().get(0) instanceof RexInputRef ref) {
                return ref.getIndex();
            }
            return null;
        }

        private void visitAggregate(Aggregate a) {
            if (postPhase) {
                throw new PlanningException("Nested aggregation (aggregate over an aggregate or after ORDER BY/LIMIT) is not supported");
            }
            if (a.getGroupType() != Aggregate.Group.SIMPLE) {
                throw new PlanningException("GROUPING SETS / ROLLUP / CUBE are not supported");
            }
            List<Expr> groups = new ArrayList<>();
            List<DType> outTypes = new ArrayList<>();
            for (int g : a.getGroupSet()) {
                groups.add(current.get(g));
                outTypes.add(current.get(g).type());
            }
            List<AggCall> aggs = new ArrayList<>();
            for (AggregateCall call : a.getAggCallList()) {
                if (call.isDistinct()) throw new PlanningException("COUNT(DISTINCT ...) and other DISTINCT aggregates are not supported yet");
                if (call.filterArg >= 0) throw new PlanningException("Aggregate FILTER clauses are not supported");
                SqlKind kind = call.getAggregation().getKind();
                Expr arg = call.getArgList().isEmpty() ? null : current.get(call.getArgList().get(0));
                AggKind k = switch (kind) {
                    case COUNT -> arg == null ? AggKind.COUNT_STAR : AggKind.COUNT;
                    case SUM -> AggKind.SUM;
                    case SUM0 -> AggKind.SUM0;
                    case MIN -> AggKind.MIN;
                    case MAX -> AggKind.MAX;
                    case AVG -> AggKind.AVG;
                    default -> throw new PlanningException("Aggregate function not supported: " + call.getAggregation().getName());
                };
                if (call.getArgList().size() > 1) throw new PlanningException("Multi-argument aggregates are not supported");
                DType type = resultType(k, arg, toDType(call.getType()));
                aggs.add(new AggCall(k, arg, type, call.getName()));
                outTypes.add(type);
            }
            aggregate = new AggSpec(groups, aggs);
            enterPostPhase(outTypes);
        }

        /** Exact, PostgreSQL-compatible result types: SUM(int) is BIGINT, AVG(exact) is DECIMAL(38,6). */
        private DType resultType(AggKind k, Expr arg, DType calcite) {
            return switch (k) {
                case COUNT_STAR, COUNT -> DType.BIGINT;
                case SUM, SUM0 -> arg.type().isIntegral() ? DType.BIGINT
                        : arg.type().kind() == DType.Kind.DOUBLE ? DType.DOUBLE
                        : DType.decimal(38, arg.type().scale());
                case AVG -> arg.type().kind() == DType.Kind.DOUBLE ? DType.DOUBLE : DType.decimal(38, 6);
                case MIN, MAX -> arg.type();
            };
        }

        private void visitSort(Sort s) {
            List<Values.SortKey> keys = new ArrayList<>();
            for (RelFieldCollation fc : s.getCollation().getFieldCollations()) {
                boolean desc = fc.getDirection().isDescending();
                RelFieldCollation.NullDirection nd = fc.nullDirection == RelFieldCollation.NullDirection.UNSPECIFIED
                        ? fc.getDirection().defaultNullDirection() : fc.nullDirection;
                keys.add(new Values.SortKey(fc.getFieldIndex(), desc, nd == RelFieldCollation.NullDirection.FIRST));
            }
            long offset = s.offset == null ? 0 : longLiteral(s.offset);
            Long fetch = s.fetch == null ? null : longLiteral(s.fetch);
            if (!postPhase) {
                // Plain row query. Each worker can safely keep only its local top (offset+fetch) rows,
                // because the global top-N rows are always within the union of per-partition top-N rows.
                // (This is NOT true after aggregation - see visitAggregate - so no pushdown there.)
                projections = current;
                if (fetch != null && postOps.isEmpty()) {
                    localSort = keys;
                    localLimit = offset + fetch;
                }
                enterPostPhase(current.stream().map(Expr::type).toList());
            }
            postOps.add(new PostOp.Sort(keys, offset, fetch));
        }

        private long longLiteral(RexNode n) {
            if (n instanceof RexLiteral l) return l.getValueAs(BigDecimal.class).longValueExact();
            throw new PlanningException("LIMIT/OFFSET must be literal numbers");
        }

        private void enterPostPhase(List<DType> types) {
            postPhase = true;
            current = identity(types);
        }

        private List<Expr> identity(List<DType> types) {
            List<Expr> id = new ArrayList<>();
            for (int i = 0; i < types.size(); i++) id.add(new Expr.Col(i, types.get(i)));
            return id;
        }

        private List<Expr> baseColumns(TableDef t, int offset) {
            List<Expr> cols = new ArrayList<>();
            for (int i = 0; i < t.columns().size(); i++) cols.add(new Expr.Col(offset + i, t.columns().get(i).type()));
            return cols;
        }

        private TableDef table(TableScan scan) {
            List<String> qn = scan.getTable().getQualifiedName();
            String name = qn.get(qn.size() - 1);
            return manifest.table(name).orElseThrow(() -> new PlanningException("Unknown table " + name));
        }

        private PlanningException unsupported(RelNode node) {
            String name = node.getRelTypeName().replace("Logical", "");
            return new PlanningException("SQL feature not implemented by the engine: " + name
                    + " (supported: single table or two-table INNER JOIN, WHERE, GROUP BY with COUNT/SUM/MIN/MAX/AVG, HAVING, ORDER BY, LIMIT)");
        }

        // ---------------------------------------------------------------- RexNode -> Expr

        Expr rex(RexNode n) {
            if (n instanceof RexInputRef ref) return current.get(ref.getIndex());
            if (n instanceof RexLiteral lit) return literal(lit);
            if (!(n instanceof RexCall call)) {
                throw new PlanningException("Unsupported expression: " + n);
            }
            if (call.getKind() == SqlKind.SEARCH) {
                return rex(RexUtil.expandSearch(rexBuilder, null, call));
            }
            DType type = toDType(call.getType());
            List<Expr> args = call.getOperands().stream().map(this::rex).toList();
            String op = switch (call.getKind()) {
                case EQUALS -> "EQ";
                case NOT_EQUALS -> "NE";
                case LESS_THAN -> "LT";
                case LESS_THAN_OR_EQUAL -> "LE";
                case GREATER_THAN -> "GT";
                case GREATER_THAN_OR_EQUAL -> "GE";
                case AND -> "AND";
                case OR -> "OR";
                case NOT -> "NOT";
                case IS_NULL -> "IS_NULL";
                case IS_NOT_NULL -> "IS_NOT_NULL";
                case IS_TRUE -> "IS_TRUE";
                case IS_FALSE -> "IS_FALSE";
                case IS_NOT_TRUE -> "IS_NOT_TRUE";
                case IS_NOT_FALSE -> "IS_NOT_FALSE";
                case PLUS -> "PLUS";
                case MINUS -> "MINUS";
                case TIMES -> "TIMES";
                case DIVIDE -> "DIVIDE";
                case MOD -> "MOD";
                case MINUS_PREFIX -> "NEG";
                case PLUS_PREFIX -> null;
                case CAST -> "CAST";
                case COALESCE -> "COALESCE";
                case CASE -> "CASE";
                case LIKE -> {
                    if (args.size() > 2) throw new PlanningException("LIKE ... ESCAPE is not supported");
                    yield "LIKE";
                }
                case OTHER_FUNCTION -> switch (call.getOperator().getName().toUpperCase()) {
                    case "UPPER" -> "UPPER";
                    case "LOWER" -> "LOWER";
                    default -> throw new PlanningException("Function not implemented by the engine: " + call.getOperator().getName());
                };
                default -> throw new PlanningException("Operator not implemented by the engine: " + call.getOperator().getName());
            };
            if (op == null) return args.get(0);
            return new Expr.Call(op, args, type);
        }

        private Expr literal(RexLiteral lit) {
            DType type = toDType(lit.getType());
            if (lit.isNull()) return new Expr.Lit(null, type);
            String text = switch (type.kind()) {
                case BOOLEAN -> String.valueOf(lit.getValueAs(Boolean.class));
                case VARCHAR -> lit.getValueAs(String.class);
                default -> lit.getValueAs(BigDecimal.class).toPlainString();
            };
            return new Expr.Lit(text, type);
        }

        // ---------------------------------------------------------------- build

        QueryPlan build(String sql, String logical, List<String> names) {
            if (!postPhase) {
                projections = current;
                enterPostPhase(current.stream().map(Expr::type).toList());
            }
            List<DType> outTypes = current.stream().map(Expr::type).toList();

            Set<Integer> needed = new TreeSet<>();
            filters.forEach(f -> Expr.collectColumns(f, needed));
            if (join != null) {
                join.leftKeys().forEach(needed::add);
                join.rightKeys().forEach(k -> needed.add(k + leftWidth));
                if (join.residual() != null) Expr.collectColumns(join.residual(), needed);
            }
            if (aggregate != null) {
                aggregate.groupExprs().forEach(g -> Expr.collectColumns(g, needed));
                aggregate.aggs().forEach(a -> { if (a.arg() != null) Expr.collectColumns(a.arg(), needed); });
            } else {
                projections.forEach(p -> Expr.collectColumns(p, needed));
            }
            List<Integer> leftNeeded = needed.stream().filter(i -> i < leftWidth).toList();
            List<Integer> rightNeeded = needed.stream().filter(i -> i >= leftWidth).map(i -> i - leftWidth).toList();

            Expr filter = filters.isEmpty() ? null
                    : filters.size() == 1 ? filters.get(0) : new Expr.Call("AND", filters, DType.BOOLEAN);
            return new QueryPlan(sql, leftTable, rightTable, leftWidth, rightWidth, leftNeeded, rightNeeded,
                    join, filter, aggregate, aggregate == null ? projections : null, localSort, localLimit,
                    postOps, names, outTypes, logical);
        }
    }
}
