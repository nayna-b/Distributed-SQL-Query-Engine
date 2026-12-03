package com.dsql.core.catalog;

import java.util.List;

public record TableDef(String name, List<ColumnDef> columns, List<FileDef> files) {

    public int columnIndex(String column) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equalsIgnoreCase(column)) return i;
        }
        return -1;
    }

    public long totalRows() {
        return files.stream().flatMap(f -> f.rowGroups().stream()).mapToLong(RowGroupDef::rows).sum();
    }

    public long totalBytes() {
        return files.stream().mapToLong(FileDef::sizeBytes).sum();
    }

    public int rowGroupCount() {
        return files.stream().mapToInt(f -> f.rowGroups().size()).sum();
    }
}
