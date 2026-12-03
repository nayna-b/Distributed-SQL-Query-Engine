package com.dsql.core.plan;

import com.dsql.core.catalog.ColumnDef;
import com.dsql.core.catalog.DType;
import com.dsql.core.catalog.Manifest;
import com.dsql.core.catalog.TableDef;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.LinkedHashMap;
import java.util.Map;

/** Exposes the manifest's tables to Calcite so it can validate names and types. */
final class CatalogSchema extends AbstractSchema {
    private final Manifest manifest;

    CatalogSchema(Manifest manifest) {
        this.manifest = manifest;
    }

    @Override
    protected Map<String, Table> getTableMap() {
        Map<String, Table> m = new LinkedHashMap<>();
        for (TableDef t : manifest.tables()) m.put(t.name().toLowerCase(), new ManifestTable(t));
        return m;
    }

    private static final class ManifestTable extends AbstractTable {
        private final TableDef def;

        ManifestTable(TableDef def) { this.def = def; }

        @Override
        public RelDataType getRowType(RelDataTypeFactory f) {
            RelDataTypeFactory.Builder b = f.builder();
            for (ColumnDef c : def.columns()) {
                b.add(c.name().toLowerCase(), f.createTypeWithNullability(toCalcite(f, c.type()), true));
            }
            return b.build();
        }
    }

    static RelDataType toCalcite(RelDataTypeFactory f, DType t) {
        return switch (t.kind()) {
            case BOOLEAN -> f.createSqlType(SqlTypeName.BOOLEAN);
            case INTEGER -> f.createSqlType(SqlTypeName.INTEGER);
            case BIGINT -> f.createSqlType(SqlTypeName.BIGINT);
            case DOUBLE -> f.createSqlType(SqlTypeName.DOUBLE);
            case DECIMAL -> f.createSqlType(SqlTypeName.DECIMAL, t.precision(), t.scale());
            case VARCHAR -> f.createSqlType(SqlTypeName.VARCHAR);
        };
    }
}
