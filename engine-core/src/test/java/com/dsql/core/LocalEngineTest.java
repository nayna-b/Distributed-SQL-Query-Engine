package com.dsql.core;

import com.dsql.core.catalog.ColumnDef;
import com.dsql.core.catalog.DType;
import com.dsql.core.catalog.FileDef;
import com.dsql.core.catalog.Manifest;
import com.dsql.core.catalog.RowGroupDef;
import com.dsql.core.catalog.TableDef;
import com.dsql.core.exec.LocalEngine;
import com.dsql.core.exec.QueryResult;
import com.dsql.core.plan.JoinStrategy;
import com.dsql.core.plan.PlanningException;
import com.dsql.core.plan.SqlPlanner;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Milestone 1: the engine, in one process, matches answers computed independently in plain Java. */
class LocalEngineTest {

    @TempDir static Path dir;
    static LocalEngine engine;
    static final List<Object[]> TRIPS = new ArrayList<>(); // trip_id, zone, fare_cents, passengers
    static final Map<Integer, String> BOROUGH = new HashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        Random rnd = new Random(7);
        long id = 1;
        List<FileDef> files = new ArrayList<>();
        MessageType schema = MessageTypeParser.parseMessageType(
                "message trips { optional int64 trip_id; optional int32 pickup_zone_id; "
                        + "optional int64 fare_amount_cents; optional int32 passenger_count; }");
        for (int f = 0; f < 5; f++) {
            List<Object[]> rows = new ArrayList<>();
            int n = f == 3 ? 0 : 400 + rnd.nextInt(300);              // file 3: empty partition
            for (int i = 0; i < n; i++) {
                Integer zone = rnd.nextInt(50) == 0 ? null : 1 + rnd.nextInt(40);   // NULL keys
                long fare = f == 4 ? -rnd.nextInt(500) : rnd.nextInt(6000) - 300;   // file 4: all filtered out
                Integer pax = rnd.nextInt(10) == 0 ? null : 1 + rnd.nextInt(4);
                rows.add(new Object[]{id++, zone, fare, pax});
            }
            TRIPS.addAll(rows);
            files.add(write(schema, "trips/part-" + f + ".parquet", rows, (g, r) -> {
                g.append("trip_id", (Long) r[0]);
                if (r[1] != null) g.append("pickup_zone_id", (Integer) r[1]);
                g.append("fare_amount_cents", (Long) r[2]);
                if (r[3] != null) g.append("passenger_count", (Integer) r[3]);
            }));
        }
        TableDef trips = new TableDef("trips", List.of(
                new ColumnDef("trip_id", DType.BIGINT, null),
                new ColumnDef("pickup_zone_id", DType.INTEGER, null),
                new ColumnDef("fare_amount", DType.decimal(12, 2), "fare_amount_cents"),
                new ColumnDef("passenger_count", DType.INTEGER, null)), files);

        MessageType zs = MessageTypeParser.parseMessageType(
                "message zones { optional int32 zone_id; optional binary borough (UTF8); }");
        List<Object[]> zrows = new ArrayList<>();
        String[] b = {"Manhattan", "Brooklyn", "Queens", "Bronx"};
        for (int z = 1; z <= 35; z++) { zrows.add(new Object[]{z, b[z % 4]}); BOROUGH.put(z, b[z % 4]); } // zones 36-40 unmatched
        FileDef zf = write(zs, "zones/zones.parquet", zrows, (g, r) -> {
            g.append("zone_id", (Integer) r[0]);
            g.append("borough", (String) r[1]);
        });
        TableDef zones = new TableDef("zones", List.of(
                new ColumnDef("zone_id", DType.INTEGER, null),
                new ColumnDef("borough", DType.VARCHAR, null)), List.of(zf));

        Manifest m = new Manifest("test-v1", "unit test", List.of(trips, zones));
        Files.createDirectories(dir.resolve("work"));
        engine = new LocalEngine(m, dir, dir.resolve("work"));
    }

    interface Filler { void fill(Group g, Object[] row); }

    static FileDef write(MessageType schema, String rel, List<Object[]> rows, Filler filler) throws Exception {
        Path p = dir.resolve(rel);
        Files.createDirectories(p.getParent());
        SimpleGroupFactory f = new SimpleGroupFactory(schema);
        try (ParquetWriter<Group> w = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(p.toUri()))
                .withType(schema).withConf(new Configuration()).build()) {
            for (Object[] r : rows) {
                Group g = f.newGroup();
                filler.fill(g, r);
                w.write(g);
            }
        }
        List<RowGroupDef> rgs = rows.isEmpty() ? List.of() : List.of(new RowGroupDef(0, rows.size(), Files.size(p)));
        return new FileDef(rel, Files.size(p), null, rgs);
    }

    static BigDecimal money(long cents) { return BigDecimal.valueOf(cents, 2); }

    @Test
    void sampleTopTenAggregationMatches() throws Exception {
        QueryResult r = engine.query("""
                SELECT pickup_zone_id, COUNT(*) AS trips, SUM(fare_amount) AS revenue
                FROM trips WHERE fare_amount > 0
                GROUP BY pickup_zone_id ORDER BY revenue DESC, pickup_zone_id LIMIT 10;""");

        Map<Integer, long[]> agg = new HashMap<>();
        for (Object[] t : TRIPS) {
            if ((Long) t[2] <= 0) continue;
            long[] a = agg.computeIfAbsent((Integer) t[1], k -> new long[2]); // null zone is its own group
            a[0]++; a[1] += (Long) t[2];
        }
        List<Map.Entry<Integer, long[]>> expected = agg.entrySet().stream()
                .sorted((x, y) -> {
                    int c = Long.compare(y.getValue()[1], x.getValue()[1]);
                    if (c != 0) return c;
                    if (x.getKey() == null) return 1; if (y.getKey() == null) return -1;
                    return Integer.compare(x.getKey(), y.getKey());
                }).limit(10).toList();

        assertEquals(List.of("pickup_zone_id", "trips", "revenue"), r.columns());
        assertEquals(10, r.rows().size());
        for (int i = 0; i < 10; i++) {
            var e = expected.get(i);
            assertEquals(e.getKey() == null ? null : e.getKey().longValue(), r.rows().get(i).get(0));
            assertEquals(e.getValue()[0], r.rows().get(i).get(1));
            assertEquals(money(e.getValue()[1]).toPlainString(), r.rows().get(i).get(2));
        }
    }

    @Test
    void globalAggregateOverEmptyInputReturnsOneRow() throws Exception {
        QueryResult r = engine.query("SELECT COUNT(*), SUM(fare_amount), MAX(passenger_count) FROM trips WHERE fare_amount > 1000000");
        assertEquals(1, r.rows().size());
        assertEquals(Arrays.asList(0L, null, null), r.rows().get(0));
    }

    @Test
    void countColumnSkipsNullsAndAvgIsExact() throws Exception {
        QueryResult r = engine.query("SELECT COUNT(passenger_count), COUNT(*), AVG(fare_amount) FROM trips");
        long nonNull = TRIPS.stream().filter(t -> t[3] != null).count();
        BigDecimal sum = TRIPS.stream().map(t -> money((Long) t[2])).reduce(BigDecimal.ZERO, BigDecimal::add);
        assertEquals(nonNull, r.rows().get(0).get(0));
        assertEquals((long) TRIPS.size(), r.rows().get(0).get(1));
        assertEquals(sum.divide(BigDecimal.valueOf(TRIPS.size()), 6, java.math.RoundingMode.HALF_UP).toPlainString(),
                r.rows().get(0).get(2));
    }

    @Test
    void broadcastAndPartitionedJoinsAgree() throws Exception {
        String sql = "SELECT z.borough, COUNT(*) AS trips, SUM(t.fare_amount) AS revenue "
                + "FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id "
                + "WHERE t.fare_amount > 0 GROUP BY z.borough ORDER BY revenue DESC";
        Map<String, long[]> exp = new TreeMap<>();
        for (Object[] t : TRIPS) {
            if (t[1] == null || (Long) t[2] <= 0 || !BOROUGH.containsKey((Integer) t[1])) continue;
            long[] a = exp.computeIfAbsent(BOROUGH.get((Integer) t[1]), k -> new long[2]);
            a[0]++; a[1] += (Long) t[2];
        }
        QueryResult b = engine.query(sql, new SqlPlanner.Options(JoinStrategy.BROADCAST, 1 << 20, 4));
        QueryResult p = engine.query(sql, new SqlPlanner.Options(JoinStrategy.PARTITIONED, 1 << 20, 4));
        assertEquals(b.rows(), p.rows());
        Map<String, List<Object>> got = b.rows().stream().collect(Collectors.toMap(x -> (String) x.get(0), x -> x));
        assertEquals(exp.keySet(), got.keySet());
        exp.forEach((k, v) -> {
            assertEquals(v[0], got.get(k).get(1));
            assertEquals(money(v[1]).toPlainString(), got.get(k).get(2));
        });
    }

    @Test
    void rowQueryWithLocalTopNPushdown() throws Exception {
        QueryResult r = engine.query("SELECT trip_id, fare_amount FROM trips ORDER BY fare_amount DESC, trip_id LIMIT 5");
        List<Object[]> exp = TRIPS.stream()
                .sorted(Comparator.comparing((Object[] t) -> -(Long) t[2]).thenComparing(t -> (Long) t[0]))
                .limit(5).toList();
        for (int i = 0; i < 5; i++) {
            assertEquals(exp.get(i)[0], r.rows().get(i).get(0));
            assertEquals(money((Long) exp.get(i)[2]).toPlainString(), r.rows().get(i).get(1));
        }
    }

    @Test
    void havingRunsAfterGlobalMerge() throws Exception {
        QueryResult r = engine.query("SELECT pickup_zone_id, COUNT(*) c FROM trips GROUP BY pickup_zone_id HAVING COUNT(*) > 70 ORDER BY pickup_zone_id");
        Map<Integer, Long> counts = new HashMap<>();
        for (Object[] t : TRIPS) counts.merge((Integer) t[1], 1L, Long::sum);
        List<Integer> exp = counts.entrySet().stream().filter(e -> e.getValue() > 70 && e.getKey() != null)
                .map(Map.Entry::getKey).sorted().toList();
        List<Object> got = r.rows().stream().map(x -> x.get(0)).filter(Objects::nonNull).toList();
        assertEquals(exp.stream().map(Integer::longValue).toList(), got);
    }

    @Test
    void unsupportedFeaturesGiveClearErrors() {
        PlanningException e = assertThrows(PlanningException.class,
                () -> engine.query("SELECT COUNT(DISTINCT pickup_zone_id) FROM trips"));
        assertTrue(e.getMessage().contains("DISTINCT"), e.getMessage());
        e = assertThrows(PlanningException.class, () -> engine.query("SELECT nope FROM trips"));
        assertTrue(e.getMessage().startsWith("Validation error"), e.getMessage());
        e = assertThrows(PlanningException.class,
                () -> engine.query("SELECT * FROM trips t LEFT JOIN zones z ON t.pickup_zone_id = z.zone_id"));
        assertTrue(e.getMessage().contains("INNER"), e.getMessage());
    }
}
