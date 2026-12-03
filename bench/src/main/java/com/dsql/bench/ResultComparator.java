package com.dsql.bench;

import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Compares the engine's complete result with PostgreSQL's, row by row and value by value.
 * Integers and decimals must match exactly (decimals are compared at the engine's declared scale, which
 * only matters for AVG). Doubles allow a 1e-9 relative difference because floating-point sums depend on
 * addition order, which no parallel engine controls. Row order is compared when the SQL has ORDER BY.
 */
public final class ResultComparator {
    private ResultComparator() {}

    public record Outcome(boolean match, int engineRows, int referenceRows, String detail) {}

    public static List<List<Object>> reference(Connection pg, String sql) throws Exception {
        List<List<Object>> rows = new ArrayList<>();
        try (Statement s = pg.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                List<Object> row = new ArrayList<>();
                for (int i = 1; i <= md.getColumnCount(); i++) row.add(rs.getObject(i));
                rows.add(row);
            }
        }
        return rows;
    }

    public static Outcome compare(String sql, JsonNode engineResult, List<List<Object>> ref) {
        JsonNode rows = engineResult.path("rows");
        JsonNode types = engineResult.path("types");
        List<List<String>> e = new ArrayList<>(), r = new ArrayList<>();
        for (JsonNode row : rows) {
            List<String> c = new ArrayList<>();
            for (int i = 0; i < row.size(); i++) c.add(canon(row.get(i).isNull() ? null : row.get(i).asText(), types.path(i).asText()));
            e.add(c);
        }
        for (List<Object> row : ref) {
            List<String> c = new ArrayList<>();
            for (int i = 0; i < row.size(); i++) c.add(canon(row.get(i) == null ? null : row.get(i).toString(), types.path(i).asText()));
            r.add(c);
        }
        boolean ordered = sql.toLowerCase(Locale.ROOT).contains("order by");
        if (!ordered) {
            e.sort(ResultComparator::cmpRow);
            r.sort(ResultComparator::cmpRow);
        }
        if (e.size() != r.size()) {
            return new Outcome(false, e.size(), r.size(), "row count differs: engine " + e.size() + " vs postgres " + r.size());
        }
        for (int i = 0; i < e.size(); i++) {
            List<String> a = e.get(i), b = r.get(i);
            if (a.size() != b.size()) return new Outcome(false, e.size(), r.size(), "column count differs at row " + i);
            for (int j = 0; j < a.size(); j++) {
                if (!valueEquals(a.get(j), b.get(j), types.path(j).asText())) {
                    return new Outcome(false, e.size(), r.size(),
                            "row " + i + " col " + j + ": engine=" + a.get(j) + " postgres=" + b.get(j) + "\n  engine row: " + a + "\n  pg row:     " + b);
                }
            }
        }
        return new Outcome(true, e.size(), r.size(), ordered ? "ordered match" : "multiset match");
    }

    static String canon(String v, String type) {
        if (v == null) return null;
        if (type.startsWith("DECIMAL")) {
            int scale = Integer.parseInt(type.substring(type.indexOf(',') + 1, type.indexOf(')')));
            return new BigDecimal(v).setScale(scale, RoundingMode.HALF_UP).toPlainString();
        }
        if (type.equals("BIGINT") || type.equals("INTEGER")) return new BigDecimal(v).toBigIntegerExact().toString();
        return v;
    }

    static boolean valueEquals(String a, String b, String type) {
        if (a == null || b == null) return a == b;
        if (type.equals("DOUBLE")) {
            double x = Double.parseDouble(a), y = Double.parseDouble(b);
            return Math.abs(x - y) <= 1e-9 * Math.max(1, Math.max(Math.abs(x), Math.abs(y)));
        }
        return a.equals(b);
    }

    private static int cmpRow(List<String> a, List<String> b) {
        for (int i = 0; i < Math.min(a.size(), b.size()); i++) {
            String x = a.get(i), y = b.get(i);
            if (x == null && y == null) continue;
            if (x == null) return -1;
            if (y == null) return 1;
            int c = x.compareTo(y);
            if (c != 0) return c;
        }
        return Integer.compare(a.size(), b.size());
    }
}
