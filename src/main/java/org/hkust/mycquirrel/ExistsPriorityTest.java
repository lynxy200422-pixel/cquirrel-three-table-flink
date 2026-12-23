package org.hkust.mycquirrel;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/** Local integration test of real lineitem updates and fixed order metadata. */
public class ExistsPriorityTest {
    private static final List<String> RESULTS =
            Collections.synchronizedList(new ArrayList<String>());

    public static class CheckingSink implements SinkFunction<String> {
        @Override
        public void invoke(String value, Context context) {
            RESULTS.add(value);
            System.out.println(value);
        }
    }

    public static void main(String[] args) throws Exception {
        RESULTS.clear();
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        Map<Integer, Order> orders = new HashMap<>();
        orders.put(1, new Order(1, "1-URGENT", "1993-08-01"));
        orders.put(2, new Order(2, "2-HIGH", "1993-08-02"));
        Lineitem first = new Lineitem(1, 1, "1993-08-01", "1993-08-05");
        Lineitem second = new Lineitem(1, 2, "1993-08-10", "1993-08-15");
        Lineitem onTime = new Lineitem(1, 3, "1993-08-20", "1993-08-20");
        Lineitem otherOrder = new Lineitem(2, 1, "1993-08-01", "1993-08-05");

        env.fromElements(
                new Update<Lineitem>(Update.Operation.INSERT, first),      // 0 -> 1
                new Update<Lineitem>(Update.Operation.INSERT, second),     // 1 -> 2
                new Update<Lineitem>(Update.Operation.INSERT, onTime),     // 2 -> 2
                new Update<Lineitem>(Update.Operation.INSERT, otherOrder), // order 2: 0 -> 1
                new Update<Lineitem>(Update.Operation.DELETE, first),      // 2 -> 1
                new Update<Lineitem>(Update.Operation.DELETE, onTime),     // 1 -> 1
                new Update<Lineitem>(Update.Operation.DELETE, second))     // 1 -> 0
            .keyBy(update -> update.getData().getOrderKey())
            .process(new ExistsMembershipFunction(orders))
            .keyBy(update -> update.getData().getPriority())
            .process(new IncrementalPriorityCounter())
            .addSink(new CheckingSink());

        env.execute("My Cquirrel - EXISTS to Priority Integration Test");
        List<String> expected = Arrays.asList(
                "1-URGENT -> 1", "2-HIGH -> 1", "1-URGENT -> 0");
        if (!RESULTS.equals(expected)) {
            throw new AssertionError("Expected " + expected + ", got " + RESULTS);
        }
        System.out.println("EXISTS-PRIORITY PASS: seven lineitem updates, three result updates");
        System.out.println("Final counts {1-URGENT=0, 2-HIGH=1}");
    }
}
