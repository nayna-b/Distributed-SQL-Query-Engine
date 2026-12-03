package com.dsql.core.expr;

import com.dsql.core.catalog.DType;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Compiles {@link Expr} trees into closures. Implements SQL three-valued logic: any comparison or
 * arithmetic with NULL yields NULL; AND/OR follow Kleene logic; a filter keeps a row only if TRUE.
 */
public final class ExprCompiler {
    private ExprCompiler() {}

    public static CompiledExpr compile(Expr e) {
        if (e instanceof Expr.Col c) {
            int i = c.index();
            return row -> row[i];
        }
        if (e instanceof Expr.Lit l) {
            Object v = Values.parseLiteral(l.text(), l.type());
            return row -> v;
        }
        return compileCall((Expr.Call) e);
    }

    public static boolean isTrue(Object v) {
        return Boolean.TRUE.equals(v);
    }

    private static CompiledExpr compileCall(Expr.Call c) {
        List<CompiledExpr> a = c.args().stream().map(ExprCompiler::compile).toList();
        DType t = c.type();
        switch (c.op()) {
            case "AND": return row -> {
                boolean sawNull = false;
                for (CompiledExpr x : a) {
                    Object v = x.eval(row);
                    if (v == null) sawNull = true;
                    else if (!(Boolean) v) return Boolean.FALSE;
                }
                return sawNull ? null : Boolean.TRUE;
            };
            case "OR": return row -> {
                boolean sawNull = false;
                for (CompiledExpr x : a) {
                    Object v = x.eval(row);
                    if (v == null) sawNull = true;
                    else if ((Boolean) v) return Boolean.TRUE;
                }
                return sawNull ? null : Boolean.FALSE;
            };
            case "NOT": {
                CompiledExpr x = a.get(0);
                return row -> {
                    Object v = x.eval(row);
                    return v == null ? null : !(Boolean) v;
                };
            }
            case "IS_NULL": { CompiledExpr x = a.get(0); return row -> x.eval(row) == null; }
            case "IS_NOT_NULL": { CompiledExpr x = a.get(0); return row -> x.eval(row) != null; }
            case "IS_TRUE": { CompiledExpr x = a.get(0); return row -> Boolean.TRUE.equals(x.eval(row)); }
            case "IS_FALSE": { CompiledExpr x = a.get(0); return row -> Boolean.FALSE.equals(x.eval(row)); }
            case "IS_NOT_TRUE": { CompiledExpr x = a.get(0); return row -> !Boolean.TRUE.equals(x.eval(row)); }
            case "IS_NOT_FALSE": { CompiledExpr x = a.get(0); return row -> !Boolean.FALSE.equals(x.eval(row)); }
            case "EQ": return cmp(a, r -> r == 0, true);
            case "NE": return cmp(a, r -> r != 0, true);
            case "LT": return cmp(a, r -> r < 0, false);
            case "LE": return cmp(a, r -> r <= 0, false);
            case "GT": return cmp(a, r -> r > 0, false);
            case "GE": return cmp(a, r -> r >= 0, false);
            case "PLUS": return arith(a, t, '+');
            case "MINUS": return arith(a, t, '-');
            case "TIMES": return arith(a, t, '*');
            case "DIVIDE": return arith(a, t, '/');
            case "MOD": return arith(a, t, '%');
            case "NEG": {
                CompiledExpr x = a.get(0);
                return row -> {
                    Object v = x.eval(row);
                    if (v == null) return null;
                    if (v instanceof Long l) return -l;
                    if (v instanceof Double d) return -d;
                    return ((BigDecimal) v).negate();
                };
            }
            case "CAST": {
                CompiledExpr x = a.get(0);
                return row -> Values.cast(x.eval(row), t);
            }
            case "COALESCE": return row -> {
                for (CompiledExpr x : a) {
                    Object v = x.eval(row);
                    if (v != null) return Values.cast(v, t);
                }
                return null;
            };
            case "CASE": return row -> {
                // args: cond1, val1, cond2, val2, ..., else
                int n = a.size();
                for (int i = 0; i + 1 < n; i += 2) {
                    if (isTrue(a.get(i).eval(row))) return Values.cast(a.get(i + 1).eval(row), t);
                }
                return n % 2 == 1 ? Values.cast(a.get(n - 1).eval(row), t) : null;
            };
            case "LIKE": {
                CompiledExpr x = a.get(0);
                CompiledExpr p = a.get(1);
                return row -> {
                    Object v = x.eval(row), pat = p.eval(row);
                    if (v == null || pat == null) return null;
                    return likeToRegex(pat.toString()).matcher(v.toString()).matches();
                };
            }
            case "UPPER": { CompiledExpr x = a.get(0); return row -> { Object v = x.eval(row); return v == null ? null : v.toString().toUpperCase(); }; }
            case "LOWER": { CompiledExpr x = a.get(0); return row -> { Object v = x.eval(row); return v == null ? null : v.toString().toLowerCase(); }; }
            default:
                throw new UnsupportedOperationException("Operator not implemented by the engine: " + c.op());
        }
    }

    private interface IntPred { boolean test(int r); }

    private static CompiledExpr cmp(List<CompiledExpr> a, IntPred p, boolean equality) {
        CompiledExpr l = a.get(0), r = a.get(1);
        return row -> {
            Object x = l.eval(row), y = r.eval(row);
            if (x == null || y == null) return null;
            if (equality && !(x instanceof Number && y instanceof Number)) {
                int c = x.equals(y) ? 0 : 1;
                return p.test(c);
            }
            return p.test(Values.compare(x, y));
        };
    }

    private static CompiledExpr arith(List<CompiledExpr> a, DType t, char op) {
        CompiledExpr l = a.get(0), r = a.get(1);
        return row -> {
            Object x = l.eval(row), y = r.eval(row);
            if (x == null || y == null) return null;
            switch (t.kind()) {
                case INTEGER, BIGINT -> {
                    long p = ((Number) x).longValue(), q = ((Number) y).longValue();
                    return switch (op) {
                        case '+' -> Math.addExact(p, q);
                        case '-' -> Math.subtractExact(p, q);
                        case '*' -> Math.multiplyExact(p, q);
                        case '/' -> { if (q == 0) throw new ArithmeticException("division by zero"); yield p / q; }
                        default -> { if (q == 0) throw new ArithmeticException("division by zero"); yield p % q; }
                    };
                }
                case DOUBLE -> {
                    double p = ((Number) x).doubleValue(), q = ((Number) y).doubleValue();
                    return switch (op) {
                        case '+' -> p + q; case '-' -> p - q; case '*' -> p * q; case '/' -> p / q; default -> p % q;
                    };
                }
                default -> {
                    BigDecimal p = Values.toBigDecimal(x), q = Values.toBigDecimal(y);
                    BigDecimal res = switch (op) {
                        case '+' -> p.add(q);
                        case '-' -> p.subtract(q);
                        case '*' -> p.multiply(q);
                        case '/' -> {
                            if (q.signum() == 0) throw new ArithmeticException("division by zero");
                            yield p.divide(q, MathContext.DECIMAL128);
                        }
                        default -> p.remainder(q);
                    };
                    return t.kind() == DType.Kind.DECIMAL ? res.setScale(t.scale(), RoundingMode.HALF_UP) : res;
                }
            }
        };
    }

    private static final java.util.Map<String, Pattern> LIKE_CACHE = new java.util.concurrent.ConcurrentHashMap<>();

    private static Pattern likeToRegex(String like) {
        return LIKE_CACHE.computeIfAbsent(like, s -> {
            StringBuilder sb = new StringBuilder();
            for (char ch : s.toCharArray()) {
                if (ch == '%') sb.append(".*");
                else if (ch == '_') sb.append('.');
                else sb.append(Pattern.quote(String.valueOf(ch)));
            }
            return Pattern.compile(sb.toString(), Pattern.DOTALL);
        });
    }
}
