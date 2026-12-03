package com.dsql.core.io;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/** Compact tagged binary row format used for partial results and shuffle buckets. */
public final class RowWriter implements AutoCloseable {
    static final int MAGIC = 0x4453514C; // "DSQL"
    static final byte T_NULL = 0, T_LONG = 1, T_DOUBLE = 2, T_DEC = 3, T_STR = 4, T_BOOL = 5, T_BIGDEC = 6;

    private final DataOutputStream out;
    private final int width;
    private long rows;

    public RowWriter(Path file, int width) throws IOException {
        this(Files.newOutputStream(file), width);
    }

    public RowWriter(OutputStream os, int width) throws IOException {
        this.out = new DataOutputStream(new BufferedOutputStream(os, 1 << 16));
        this.width = width;
        out.writeInt(MAGIC);
        out.writeInt(width);
    }

    public void write(Object[] row) throws IOException {
        out.writeByte(1);
        for (int i = 0; i < width; i++) writeValue(row[i]);
        rows++;
    }

    private void writeValue(Object v) throws IOException {
        if (v == null) {
            out.writeByte(T_NULL);
        } else if (v instanceof Long l) {
            out.writeByte(T_LONG);
            out.writeLong(l);
        } else if (v instanceof Double d) {
            out.writeByte(T_DOUBLE);
            out.writeDouble(d);
        } else if (v instanceof BigDecimal d) {
            if (d.unscaledValue().bitLength() < 63) {
                out.writeByte(T_DEC);
                out.writeByte(d.scale());
                out.writeLong(d.unscaledValue().longValue());
            } else {
                out.writeByte(T_BIGDEC);
                writeString(d.toString());
            }
        } else if (v instanceof String s) {
            out.writeByte(T_STR);
            writeString(s);
        } else if (v instanceof Boolean b) {
            out.writeByte(T_BOOL);
            out.writeBoolean(b);
        } else {
            throw new IOException("Cannot encode value of type " + v.getClass());
        }
    }

    private void writeString(String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    public long rows() { return rows; }

    @Override
    public void close() throws IOException {
        out.writeByte(0);
        out.writeLong(rows); // footer: row count lets the reader detect truncated files
        out.close();
    }
}
