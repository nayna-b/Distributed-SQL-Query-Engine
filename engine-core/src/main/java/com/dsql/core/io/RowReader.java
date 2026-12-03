package com.dsql.core.io;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Consumer;

public final class RowReader {
    private RowReader() {}

    /** Streams every row of the file to the consumer; fails loudly if the file is truncated. */
    public static long forEach(Path file, Consumer<Object[]> consumer) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file), 1 << 16))) {
            if (in.readInt() != RowWriter.MAGIC) throw new IOException("Not a DSQL row file: " + file);
            int width = in.readInt();
            long rows = 0;
            while (in.readByte() == 1) {
                Object[] row = new Object[width];
                for (int i = 0; i < width; i++) row[i] = readValue(in);
                consumer.accept(row);
                rows++;
            }
            long expected = in.readLong();
            if (expected != rows) throw new IOException("Corrupt row file " + file + ": " + rows + " != " + expected);
            return rows;
        }
    }

    private static Object readValue(DataInputStream in) throws IOException {
        byte t = in.readByte();
        return switch (t) {
            case RowWriter.T_NULL -> null;
            case RowWriter.T_LONG -> in.readLong();
            case RowWriter.T_DOUBLE -> in.readDouble();
            case RowWriter.T_DEC -> {
                int scale = in.readByte();
                yield new BigDecimal(BigInteger.valueOf(in.readLong()), scale);
            }
            case RowWriter.T_BIGDEC -> new BigDecimal(readString(in));
            case RowWriter.T_STR -> readString(in);
            case RowWriter.T_BOOL -> in.readBoolean();
            default -> throw new IOException("Bad value tag " + t);
        };
    }

    private static String readString(DataInputStream in) throws IOException {
        byte[] b = new byte[in.readInt()];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }
}
