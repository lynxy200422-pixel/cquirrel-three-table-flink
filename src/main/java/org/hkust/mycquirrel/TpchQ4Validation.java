package org.hkust.mycquirrel;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/** Bounded local correctness validation against an independent SQLite Q4 oracle.
 * File paths and static collectors are for local execution, not distributed deployment.
 */
public class TpchQ4Validation {
    private static final Map<String, Integer> SNAPSHOT = new ConcurrentHashMap<>();
    private static final AtomicLong ORDER_INSERTS = new AtomicLong();
    private static final AtomicLong LINE_INSERTS = new AtomicLong();
    private static final AtomicLong ORDER_DELETES = new AtomicLong();
    private static final AtomicLong LINE_DELETES = new AtomicLong();
    private static final AtomicLong RESULT_UPDATES = new AtomicLong();

    public static class OrderFileSource implements SourceFunction<Update<Order>> {
        private final String path;
        private final boolean deletePhase;
        private volatile boolean running = true;
        public OrderFileSource(String path, boolean deletePhase) {
            this.path = path; this.deletePhase = deletePhase;
        }
        private void scan(SourceContext<Update<Order>> context, boolean deleting) throws Exception {
            try (BufferedReader reader = Files.newBufferedReader(Paths.get(path), StandardCharsets.UTF_8)) {
                String row;
                while (running && (row = reader.readLine()) != null) {
                    String[] fields = row.split("\\|", -1);
                    if (fields.length != 10 || !fields[9].isEmpty()) {
                        throw new IllegalArgumentException("Malformed orders.tbl row");
                    }
                    int key = Integer.parseInt(fields[0]);
                    if (deleting && key % 17 != 0) continue;
                    context.collect(new Update<Order>(deleting ? Update.Operation.DELETE
                            : Update.Operation.INSERT, new Order(key, fields[5], fields[4])));
                    if (deleting) ORDER_DELETES.incrementAndGet();
                    else ORDER_INSERTS.incrementAndGet();
                }
            }
        }
        @Override public void run(SourceContext<Update<Order>> context) throws Exception {
            scan(context, false);
            if (running && deletePhase) scan(context, true);
        }
        @Override public void cancel() { running = false; }
    }

    public static class LineitemFileSource implements SourceFunction<Update<Lineitem>> {
        private final String path;
        private final boolean deletePhase;
        private volatile boolean running = true;
        public LineitemFileSource(String path, boolean deletePhase) {
            this.path = path; this.deletePhase = deletePhase;
        }
        private void scan(SourceContext<Update<Lineitem>> context, boolean deleting) throws Exception {
            try (BufferedReader reader = Files.newBufferedReader(Paths.get(path), StandardCharsets.UTF_8)) {
                String row;
                while (running && (row = reader.readLine()) != null) {
                    String[] fields = row.split("\\|", -1);
                    if (fields.length != 17 || !fields[16].isEmpty()) {
                        throw new IllegalArgumentException("Malformed lineitem.tbl row");
                    }
                    int key = Integer.parseInt(fields[0]);
                    if (deleting && key % 19 != 0) continue;
                    context.collect(new Update<Lineitem>(deleting ? Update.Operation.DELETE
                            : Update.Operation.INSERT, new Lineitem(key,
                            Integer.parseInt(fields[3]), fields[11], fields[12])));
                    if (deleting) LINE_DELETES.incrementAndGet();
                    else LINE_INSERTS.incrementAndGet();
                }
            }
        }
        @Override public void run(SourceContext<Update<Lineitem>> context) throws Exception {
            scan(context, false);
            if (running && deletePhase) scan(context, true);
        }
        @Override public void cancel() { running = false; }
    }

    public static class SnapshotSink implements SinkFunction<String> {
        @Override public void invoke(String row, Context context) {
            String[] fields = row.split(" -> ");
            int count = Integer.parseInt(fields[1]);
            if (count < 0) throw new IllegalStateException("Negative Q4 aggregate");
            if (count == 0) SNAPSHOT.remove(fields[0]);
            else SNAPSHOT.put(fields[0], count);
            RESULT_UPDATES.incrementAndGet();
        }
    }

    private static void checkCount(String name, long actual, Properties expected) {
        long target = Long.parseLong(expected.getProperty(name));
        if (actual != target) {
            throw new AssertionError(name + ": expected " + target + ", got " + actual);
        }
    }
    private static Map<String, Integer> readSnapshot(Path file) throws Exception {
        Map<String, Integer> result = new TreeMap<>();
        for (String row : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            String[] fields = row.split("\t");
            result.put(fields[0], Integer.parseInt(fields[1]));
        }
        return result;
    }

    private static void validate(Path directory, boolean deleting, Properties counts) throws Exception {
        SNAPSHOT.clear();
        ORDER_INSERTS.set(0); LINE_INSERTS.set(0);
        ORDER_DELETES.set(0); LINE_DELETES.set(0); RESULT_UPDATES.set(0);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Update<Order>> orders = env.addSource(new OrderFileSource(
                directory.resolve("orders.tbl").toString(), deleting),
                TypeInformation.of(new TypeHint<Update<Order>>() {}));
        DataStream<Update<Lineitem>> lines = env.addSource(new LineitemFileSource(
                directory.resolve("lineitem.tbl").toString(), deleting),
                TypeInformation.of(new TypeHint<Update<Lineitem>>() {}));
        Q4Pipeline.build(orders, lines).addSink(new SnapshotSink());
        String phase = deleting ? "delete" : "insert";
        env.execute("TPC-H Q4 SF0.01 - " + phase);
        checkCount("orders", ORDER_INSERTS.get(), counts);
        checkCount("lineitems", LINE_INSERTS.get(), counts);
        if (deleting) {
            checkCount("order_deletes", ORDER_DELETES.get(), counts);
            checkCount("lineitem_deletes", LINE_DELETES.get(), counts);
        } else if (ORDER_DELETES.get() != 0 || LINE_DELETES.get() != 0) {
            throw new AssertionError("Unexpected deletion during insert phase");
        }
        Map<String, Integer> expected = readSnapshot(directory.resolve("expected-" + phase + ".tsv"));
        Map<String, Integer> actual = new TreeMap<>(SNAPSHOT);
        if (!actual.equals(expected)) {
            throw new AssertionError("Q4 " + phase + " mismatch: SQL=" + expected + ", Flink=" + actual);
        }
        StringBuilder output = new StringBuilder();
        System.out.println("TPC-H Q4 " + phase.toUpperCase() + " PASS: Flink equals SQLite SQL");
        System.out.println("Input INSERTs: orders=" + ORDER_INSERTS.get() + ", lineitems=" + LINE_INSERTS.get());
        System.out.println("Input DELETEs: orders=" + ORDER_DELETES.get() + ", lineitems=" + LINE_DELETES.get());
        System.out.println("Result updates=" + RESULT_UPDATES.get());
        for (Map.Entry<String, Integer> row : actual.entrySet()) {
            System.out.println(row.getKey() + " -> " + row.getValue());
            output.append(row.getKey()).append('\t').append(row.getValue()).append('\n');
        }
        Files.write(directory.resolve("actual-" + phase + ".tsv"),
                output.toString().getBytes(StandardCharsets.UTF_8));
    }
    public static void main(String[] args) throws Exception {
        Path directory = Paths.get(args.length == 0 ? "data/tpch-sf001" : args[0]);
        Properties counts = new Properties();
        try (BufferedReader reader = Files.newBufferedReader(
                directory.resolve("baseline-counts.properties"), StandardCharsets.UTF_8)) {
            counts.load(reader);
        }
        validate(directory, false, counts);
        // A separate bounded job replays the data then deletions, with fresh Flink state.
        // Within each source INSERTs precede DELETEs; no global phase barrier is implied.
        validate(directory, true, counts);
        System.out.println("TPC-H REAL-DATA VALIDATION PASS: both snapshots match independent SQL");
    }
}
