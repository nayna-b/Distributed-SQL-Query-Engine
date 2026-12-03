package com.dsql.core.catalog;

/**
 * A logical column. {@code parquetColumn} names the physical column in the files; for DECIMAL columns
 * the physical column holds the unscaled integer (e.g. integer cents for DECIMAL(12,2)), which keeps
 * money exact end to end.
 */
public record ColumnDef(String name, DType type, String parquetColumn) {
    public String physicalName() {
        return parquetColumn == null || parquetColumn.isBlank() ? name : parquetColumn;
    }
}
