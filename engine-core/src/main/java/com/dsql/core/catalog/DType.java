package com.dsql.core.catalog;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Locale;

/**
 * SQL value type used across planning, execution and result encoding.
 * Runtime value representation:
 * BOOLEAN -> Boolean, INTEGER/BIGINT -> Long, DOUBLE -> Double,
 * DECIMAL -> BigDecimal (exact, used for money), VARCHAR -> String, null -> SQL NULL.
 */
public record DType(Kind kind, int precision, int scale) {

    public enum Kind { BOOLEAN, INTEGER, BIGINT, DOUBLE, DECIMAL, VARCHAR }

    public static final DType BOOLEAN = new DType(Kind.BOOLEAN, 0, 0);
    public static final DType INTEGER = new DType(Kind.INTEGER, 0, 0);
    public static final DType BIGINT = new DType(Kind.BIGINT, 0, 0);
    public static final DType DOUBLE = new DType(Kind.DOUBLE, 0, 0);
    public static final DType VARCHAR = new DType(Kind.VARCHAR, 0, 0);

    public static DType decimal(int precision, int scale) {
        return new DType(Kind.DECIMAL, precision, scale);
    }

    public boolean isIntegral() {
        return kind == Kind.INTEGER || kind == Kind.BIGINT;
    }

    public boolean isNumeric() {
        return isIntegral() || kind == Kind.DOUBLE || kind == Kind.DECIMAL;
    }

    /** Parses "INTEGER", "DECIMAL(12,2)", "VARCHAR" ... */
    @JsonCreator
    public static DType parse(String s) {
        String t = s.trim().toUpperCase(Locale.ROOT);
        if (t.startsWith("DECIMAL") || t.startsWith("NUMERIC")) {
            int open = t.indexOf('(');
            if (open < 0) return decimal(19, 0);
            String[] parts = t.substring(open + 1, t.indexOf(')')).split(",");
            int p = Integer.parseInt(parts[0].trim());
            int sc = parts.length > 1 ? Integer.parseInt(parts[1].trim()) : 0;
            return decimal(p, sc);
        }
        return switch (t) {
            case "BOOLEAN", "BOOL" -> BOOLEAN;
            case "INT", "INTEGER", "INT32", "SMALLINT", "TINYINT" -> INTEGER;
            case "BIGINT", "INT64", "LONG" -> BIGINT;
            case "DOUBLE", "FLOAT", "REAL", "FLOAT8" -> DOUBLE;
            case "VARCHAR", "STRING", "TEXT", "CHAR" -> VARCHAR;
            default -> throw new IllegalArgumentException("Unknown type: " + s);
        };
    }

    @JsonValue
    @Override
    public String toString() {
        return kind == Kind.DECIMAL ? "DECIMAL(" + precision + "," + scale + ")" : kind.name();
    }
}
