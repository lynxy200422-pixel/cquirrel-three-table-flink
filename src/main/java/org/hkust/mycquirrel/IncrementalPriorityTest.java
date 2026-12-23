package org.hkust.mycquirrel;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/** Isolated Step 7.6 test with simulated EXISTS membership transitions. */
public class IncrementalPriorityTest {
    // Local-JVM test collector only; not a distributed production sink.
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

        Order order1 = new Order(1, "1-URGENT", "1993-08-01");
        Order order2 = new Order(2, "2-HIGH", "1993-08-02");

        env.fromElements(
                // Order 1: EXISTS false -> true.
                new Update<Order>(Update.Operation.INSERT, order1),
                // Order 2: EXISTS false -> true.
                new Update<Order>(Update.Operation.INSERT, order2),
                // Order 1: EXISTS true -> false.
                new Update<Order>(Update.Operation.DELETE, order1))
            .keyBy(update -> update.getData().getPriority())
            .process(new IncrementalPriorityCounter())
            .addSink(new CheckingSink());

        env.execute("My Cquirrel - Step 7.6 Incremental Priority Test");

        List<String> expected = Arrays.asList(
                "1-URGENT -> 1", "2-HIGH -> 1", "1-URGENT -> 0");
        if (!RESULTS.equals(expected)) {
            throw new AssertionError("Expected " + expected + ", got " + RESULTS);
        }
        System.out.println("STEP 7.6 PASS: final counts {1-URGENT=0, 2-HIGH=1}");
    }
}
