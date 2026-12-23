package org.hkust.mycquirrel;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;

/** Deterministic local-JVM test. Static acknowledgements are not production infrastructure. */
public class Q4PipelineTest {
    private static final Semaphore ACK = new Semaphore(0);
    private static final List<String> ACTUAL =
            Collections.synchronizedList(new ArrayList<String>());

    public static class Event implements Serializable {
        public Update<Order> order;
        public Update<Lineitem> lineitem;
        public Event() {}
        Event(Update<Order> order, Update<Lineitem> lineitem) {
            this.order = order; this.lineitem = lineitem;
        }
    }
    static Event order(Update.Operation operation, int key, String priority, String date) {
        return new Event(new Update<Order>(operation, new Order(key, priority, date)), null);
    }
    static Event line(Update.Operation operation, int key, int number, boolean late) {
        return new Event(null, new Update<Lineitem>(operation,
                new Lineitem(key, number, "1993-08-01", late ? "1993-08-05" : "1993-08-01")));
    }
    public static class EventSource implements SourceFunction<Event> {
        private final List<Event> events;
        private volatile boolean running = true;
        EventSource(List<Event> events) { this.events = events; }
        @Override public void run(SourceContext<Event> context) throws Exception {
            for (Event event : events) {
                if (!running) return;
                context.collect(event);
                if (!ACK.tryAcquire(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for input acknowledgement");
                }
            }
        }
        @Override public void cancel() { running = false; }
    }
    public static class AcknowledgingFunction extends Q4MembershipFunction {
        @Override public void processElement1(Update<Order> event, Context context,
                Collector<Update<Order>> out) throws Exception {
            super.processElement1(event, context, out); ACK.release();
        }
        @Override public void processElement2(Update<Lineitem> event, Context context,
                Collector<Update<Order>> out) throws Exception {
            super.processElement2(event, context, out); ACK.release();
        }
    }
    public static class CheckingSink implements SinkFunction<String> {
        @Override public void invoke(String value, Context context) { ACTUAL.add(value); }
    }

    // Independent oracle: rescan all stored orders and lineitems after every update.
    static SortedMap<String, Integer> recompute(Map<Integer, Order> orders,
                                               Map<String, Lineitem> lines) {
        SortedMap<String, Integer> result = new TreeMap<>();
        for (Order order : orders.values()) {
            if (order.getOrderDate().compareTo("1993-07-01") < 0
                    || order.getOrderDate().compareTo("1993-10-01") >= 0) continue;
            boolean exists = false;
            for (Lineitem item : lines.values()) {
                if (item.getOrderKey().equals(order.getOrderKey())
                        && item.getCommitDate().compareTo(item.getReceiptDate()) < 0) {
                    exists = true; break;
                }
            }
            if (exists) result.put(order.getPriority(),
                    result.getOrDefault(order.getPriority(), 0) + 1);
        }
        return result;
    }
    static int value(Map<String, Integer> values, String key) {
        return values.getOrDefault(key, 0);
    }

    public static void main(String[] args) throws Exception {
        final Update.Operation I = Update.Operation.INSERT, D = Update.Operation.DELETE;
        List<Event> events = new ArrayList<>(Arrays.asList(
                line(I, 1, 1, true),                         // lineitem arrives first
                order(I, 1, "1-URGENT", "1993-07-01"),       // lower boundary included
                line(I, 1, 2, true),                         // EXISTS unchanged
                line(I, 1, 2, true),                         // duplicate insertion
                line(D, 1, 9, true),                         // missing deletion
                order(I, 2, "1-URGENT", "1993-09-30"),
                line(I, 2, 1, true),                         // two orders in same group
                line(D, 1, 1, false),                        // delete uses stored row, not payload
                line(I, 1, 2, false),                        // replacement retracts last qualifying row
                line(I, 1, 2, true),                         // qualifying again
                order(D, 1, "1-URGENT", "1993-07-01"),
                order(I, 1, "1-URGENT", "1993-07-01"),       // lines retained across order deletion
                order(I, 1, "2-HIGH", "1993-07-01"),         // move priority
                order(I, 1, "2-HIGH", "1993-10-01"),         // upper boundary excluded
                order(I, 1, "2-HIGH", "1993-06-30"),         // before lower boundary
                order(I, 1, "2-HIGH", "1993-09-30"),
                line(D, 1, 2, true),
                line(D, 1, 2, true),                         // duplicate deletion
                order(D, 2, "1-URGENT", "1993-09-30"),
                order(D, 2, "1-URGENT", "1993-09-30")));
        Random random = new Random(42);
        String[] dates = {"1993-06-30", "1993-07-01", "1993-09-30", "1993-10-01"};
        String[] priorities = {"1-URGENT", "2-HIGH", "3-MEDIUM"};
        for (int i = 0; i < 500; i++) {
            int key = 1 + random.nextInt(8);
            Update.Operation operation = random.nextInt(4) == 0 ? D : I;
            if (random.nextBoolean()) {
                events.add(order(operation, key, priorities[random.nextInt(3)],
                        dates[random.nextInt(4)]));
            } else {
                events.add(line(operation, key, 1 + random.nextInt(5), random.nextBoolean()));
            }
        }
        // End with a known, nonempty snapshot after explicitly clearing the test database.
        for (int key = 1; key <= 8; key++) {
            events.add(order(D, key, "1-URGENT", "1993-08-01"));
            for (int number = 1; number <= 5; number++) events.add(line(D, key, number, true));
        }
        events.add(order(I, 1, "1-URGENT", "1993-07-01"));
        events.add(line(I, 1, 1, true));
        events.add(line(I, 1, 2, true));
        events.add(line(I, 2, 1, true));
        events.add(order(I, 2, "2-HIGH", "1993-09-30"));

        // Expected per-priority changelog, recomputed independently at every input prefix.
        Map<Integer, Order> orders = new HashMap<>();
        Map<String, Lineitem> lines = new HashMap<>();
        SortedMap<String, List<String>> expected = new TreeMap<>();
        SortedMap<String, Integer> before = new TreeMap<>();
        for (Event event : events) {
            if (event.order != null) {
                Order order = event.order.getData();
                if (event.order.getOperation() == I) orders.put(order.getOrderKey(), order);
                else orders.remove(order.getOrderKey());
            } else {
                Lineitem item = event.lineitem.getData();
                String identity = item.getOrderKey() + ":" + item.getLineNumber();
                if (event.lineitem.getOperation() == I) lines.put(identity, item);
                else lines.remove(identity);
            }
            SortedMap<String, Integer> after = recompute(orders, lines);
            Set<String> groups = new TreeSet<>(before.keySet());
            groups.addAll(after.keySet());
            for (String group : groups) {
                if (value(before, group) != value(after, group)) {
                    expected.computeIfAbsent(group, ignored -> new ArrayList<>())
                            .add(group + " -> " + value(after, group));
                }
            }
            before = after;
        }
        ACTUAL.clear(); ACK.drainPermits();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Event> source = env.addSource(new EventSource(events),
                TypeInformation.of(Event.class));
        DataStream<Update<Order>> orderStream = source.filter(event -> event.order != null)
                .map(event -> event.order)
                .returns(TypeInformation.of(new TypeHint<Update<Order>>() {}));
        DataStream<Update<Lineitem>> lineStream = source.filter(event -> event.lineitem != null)
                .map(event -> event.lineitem)
                .returns(TypeInformation.of(new TypeHint<Update<Lineitem>>() {}));
        Q4Pipeline.build(orderStream, lineStream, new AcknowledgingFunction())
                .addSink(new CheckingSink());
        env.execute("My Cquirrel - Complete Q4 Pipeline Correctness Test");

        SortedMap<String, List<String>> actual = new TreeMap<>();
        SortedMap<String, Integer> snapshot = new TreeMap<>();
        for (String row : ACTUAL) {
            String[] parts = row.split(" -> ");
            int count = Integer.parseInt(parts[1]);
            if (count < 0) throw new AssertionError("Negative aggregate: " + row);
            actual.computeIfAbsent(parts[0], ignored -> new ArrayList<>()).add(row);
            if (count == 0) snapshot.remove(parts[0]);
            else snapshot.put(parts[0], count);
        }
        if (!actual.equals(expected)) {
            throw new AssertionError("Per-priority changelog differs from full recomputation."
                    + "\nExpected: " + expected + "\nActual: " + actual);
        }
        if (!snapshot.equals(before)) throw new AssertionError("Final snapshot differs");
        System.out.println("Q4 PIPELINE PASS: " + events.size() + " updates checked against full recomputation");
        System.out.println("Maintained result updates: " + ACTUAL.size());
        System.out.println("Final Q4 snapshot (ORDER BY priority, zero groups omitted):");
        for (Map.Entry<String, Integer> row : snapshot.entrySet()) {
            System.out.println(row.getKey() + " -> " + row.getValue());
        }
    }
}
