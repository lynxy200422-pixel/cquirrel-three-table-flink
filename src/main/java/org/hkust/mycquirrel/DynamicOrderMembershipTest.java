package org.hkust.mycquirrel;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;

/** Local-JVM test only: acknowledgements enforce a known cross-stream update sequence. */
public class DynamicOrderMembershipTest {
    private static final Semaphore ORDER_ACK = new Semaphore(0);
    private static final Semaphore LINE_ACK = new Semaphore(0);
    private static final Semaphore ORDER_READY = new Semaphore(0);
    private static final List<String> RESULTS =
            Collections.synchronizedList(new ArrayList<String>());

    private static void await(Semaphore signal) throws Exception {
        if (!signal.tryAcquire(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting for test operator acknowledgement");
        }
    }

    public static class OrderSource implements SourceFunction<Update<Order>> {
        private volatile boolean running = true;
        @Override
        public void run(SourceContext<Update<Order>> context) throws Exception {
            Order order = new Order(1, "1-URGENT", "1993-08-01");
            if (!running) return;
            context.collect(new Update<Order>(Update.Operation.INSERT, order));
            await(ORDER_ACK);
            ORDER_READY.release();
            await(LINE_ACK);
            await(LINE_ACK);
            if (!running) return;
            context.collect(new Update<Order>(Update.Operation.DELETE, order));
            await(ORDER_ACK);
            if (!running) return;
            context.collect(new Update<Order>(Update.Operation.INSERT, order));
            await(ORDER_ACK);
        }
        @Override public void cancel() { running = false; }
    }

    public static class LineSource implements SourceFunction<Update<Lineitem>> {
        private volatile boolean running = true;
        @Override
        public void run(SourceContext<Update<Lineitem>> context) throws Exception {
            await(ORDER_READY);
            if (!running) return;
            context.collect(new Update<Lineitem>(Update.Operation.INSERT,
                    new Lineitem(1, 1, "1993-08-01", "1993-08-05")));
            context.collect(new Update<Lineitem>(Update.Operation.INSERT,
                    new Lineitem(1, 2, "1993-08-10", "1993-08-15")));
        }
        @Override public void cancel() { running = false; }
    }

    public static class AcknowledgingFunction extends DynamicOrderMembershipFunction {
        @Override
        public void processElement1(Update<Order> update, Context context,
                                    Collector<Update<Order>> out) throws Exception {
            super.processElement1(update, context, out);
            ORDER_ACK.release();
        }
        @Override
        public void processElement2(Update<Lineitem> update, Context context,
                                    Collector<Update<Order>> out) throws Exception {
            super.processElement2(update, context, out);
            LINE_ACK.release();
        }
    }

    public static class CheckingSink implements SinkFunction<String> {
        @Override
        public void invoke(String value, Context context) {
            RESULTS.add(value);
            System.out.println(value);
        }
    }

    public static void main(String[] args) throws Exception {
        RESULTS.clear();
        ORDER_ACK.drainPermits();
        LINE_ACK.drainPermits();
        ORDER_READY.drainPermits();
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Update<Order>> orders = env.addSource(new OrderSource(),
                TypeInformation.of(new TypeHint<Update<Order>>() {}));
        DataStream<Update<Lineitem>> lineitems = env.addSource(new LineSource(),
                TypeInformation.of(new TypeHint<Update<Lineitem>>() {}));
        orders.connect(lineitems)
            .keyBy(update -> update.getData().getOrderKey(),
                   update -> update.getData().getOrderKey())
            .process(new AcknowledgingFunction())
            .keyBy(update -> update.getData().getPriority())
            .process(new IncrementalPriorityCounter())
            .addSink(new CheckingSink());
        env.execute("My Cquirrel - Dynamic Order Membership Test");
        List<String> expected = Arrays.asList(
                "1-URGENT -> 1", "1-URGENT -> 0", "1-URGENT -> 1");
        if (!RESULTS.equals(expected)) {
            throw new AssertionError("Expected " + expected + ", got " + RESULTS);
        }
        System.out.println("DYNAMIC-ORDER PASS: five input updates, three result updates");
    }
}
