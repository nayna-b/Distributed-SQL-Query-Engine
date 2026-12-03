package com.dsql.core.exec;

import com.dsql.core.catalog.DType;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/** Final result. Decimal values are rendered as plain strings so JSON never rounds money. */
public record QueryResult(List<String> columns, List<DType> types, List<List<Object>> rows) {

    public static QueryResult of(List<String> columns, List<DType> types, List<Object[]> rows) {
        List<List<Object>> out = new ArrayList<>(rows.size());
        for (Object[] r : rows) {
            List<Object> row = new ArrayList<>(r.length);
            for (Object v : r) row.add(v instanceof BigDecimal d ? d.toPlainString() : v);
            out.add(row);
        }
        return new QueryResult(columns, types, out);
    }
}
