package org.hkust.mycquirrel;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Small teaching operator: fixed, date-qualified orders and valid lineitem updates.
 * Dynamic orders, duplicate updates and invalid deletions are outside this step.
 */
public class ExistsMembershipFunction
        extends KeyedProcessFunction<Integer, Update<Lineitem>, Update<Order>> {
    private final Map<Integer, Order> orders;
    private transient ValueState<Integer> qualifyingCountState;

    public ExistsMembershipFunction(Map<Integer, Order> orders) {
        this.orders = new HashMap<>(orders);
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        qualifyingCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("membership-qualifying-count", Integer.class));
    }

    @Override
    public void processElement(Update<Lineitem> update, Context context,
                               Collector<Update<Order>> out) throws Exception {
        Lineitem lineitem = update.getData();
        Order order = orders.get(context.getCurrentKey());
        if (order == null) {
            throw new IllegalArgumentException("Test fixture has no order for "
                    + context.getCurrentKey());
        }
        Integer storedCount = qualifyingCountState.value();
        int oldCount = storedCount == null ? 0 : storedCount;
        int delta;
        if (update.getOperation() == Update.Operation.INSERT) {
            delta = 1;
        } else if (update.getOperation() == Update.Operation.DELETE) {
            delta = -1;
        } else {
            throw new IllegalArgumentException("Missing lineitem operation");
        }
        boolean qualifying = lineitem.getCommitDate()
                .compareTo(lineitem.getReceiptDate()) < 0;
        int newCount = oldCount + (qualifying ? delta : 0);
        if (newCount < 0) {
            throw new IllegalStateException("Qualifying count cannot be negative");
        }
        qualifyingCountState.update(newCount);
        boolean oldExists = oldCount > 0;
        boolean newExists = newCount > 0;
        if (!oldExists && newExists) {
            out.collect(new Update<Order>(Update.Operation.INSERT, order));
        } else if (oldExists && !newExists) {
            out.collect(new Update<Order>(Update.Operation.DELETE, order));
        }
        // Unchanged EXISTS emits nothing to the priority counter.
    }
}
