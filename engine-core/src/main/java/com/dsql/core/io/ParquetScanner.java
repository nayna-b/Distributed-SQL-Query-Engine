package com.dsql.core.io;

import com.dsql.core.catalog.ColumnDef;
import com.dsql.core.catalog.DType;
import com.dsql.core.catalog.TableDef;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Reads exactly one Parquet row group, materializing only the columns the plan needs (column pruning).
 * Each emitted row has the full table width; unread columns are null.
 */
public final class ParquetScanner {

    private static final Configuration CONF = new Configuration();

    public record ScanStats(long rows, long bytesRead) {}

    private ParquetScanner() {}

    public static ScanStats scan(Path file, int rowGroup, TableDef table, List<Integer> neededColumns,
                                 Consumer<Object[]> sink) throws IOException {
        int width = table.columns().size();
        try (ParquetFileReader reader = ParquetFileReader.open(
                HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.toUri()), CONF))) {
            MessageType fileSchema = reader.getFooter().getFileMetaData().getSchema();

            // Always read at least one column so COUNT(*) still sees every row.
            List<Integer> cols = neededColumns.isEmpty() ? List.of(0) : neededColumns;
            List<Type> fields = new ArrayList<>();
            int[] tableIndex = new int[cols.size()];
            ColumnDef[] defs = new ColumnDef[cols.size()];
            for (int i = 0; i < cols.size(); i++) {
                defs[i] = table.columns().get(cols.get(i));
                tableIndex[i] = cols.get(i);
                if (!fileSchema.containsField(defs[i].physicalName())) {
                    throw new IOException("Column " + defs[i].physicalName() + " missing in " + file);
                }
                fields.add(fileSchema.getType(defs[i].physicalName()));
            }
            MessageType projection = new MessageType(fileSchema.getName(), fields);
            reader.setRequestedSchema(projection);

            BlockMetaData block = reader.getRowGroups().get(rowGroup);
            long bytes = 0;
            Set<String> wanted = new java.util.HashSet<>();
            for (ColumnDef d : defs) wanted.add(d.physicalName());
            for (ColumnChunkMetaData c : block.getColumns()) {
                if (wanted.contains(c.getPath().toDotString())) bytes += c.getTotalSize();
            }

            PageReadStore pages = reader.readRowGroup(rowGroup);
            long n = pages.getRowCount();
            MessageColumnIO io = new ColumnIOFactory().getColumnIO(projection, fileSchema);
            RecordReader<Group> rr = io.getRecordReader(pages, new GroupRecordConverter(projection));

            PrimitiveType.PrimitiveTypeName[] phys = new PrimitiveType.PrimitiveTypeName[defs.length];
            for (int i = 0; i < defs.length; i++) phys[i] = fields.get(i).asPrimitiveType().getPrimitiveTypeName();

            for (long r = 0; r < n; r++) {
                Group g = rr.read();
                Object[] row = new Object[width];
                for (int i = 0; i < defs.length; i++) {
                    if (g.getFieldRepetitionCount(i) == 0) continue; // NULL
                    row[tableIndex[i]] = convert(g, i, phys[i], defs[i].type());
                }
                sink.accept(row);
            }
            return new ScanStats(n, bytes);
        }
    }

    private static Object convert(Group g, int i, PrimitiveType.PrimitiveTypeName phys, DType type) {
        switch (type.kind()) {
            case DECIMAL -> {
                long unscaled = phys == PrimitiveType.PrimitiveTypeName.INT32 ? g.getInteger(i, 0) : g.getLong(i, 0);
                return BigDecimal.valueOf(unscaled, type.scale());
            }
            case INTEGER, BIGINT -> {
                return phys == PrimitiveType.PrimitiveTypeName.INT32 ? (long) g.getInteger(i, 0) : g.getLong(i, 0);
            }
            case DOUBLE -> {
                return phys == PrimitiveType.PrimitiveTypeName.FLOAT ? (double) g.getFloat(i, 0) : g.getDouble(i, 0);
            }
            case BOOLEAN -> {
                return g.getBoolean(i, 0);
            }
            default -> {
                return g.getString(i, 0);
            }
        }
    }
}
