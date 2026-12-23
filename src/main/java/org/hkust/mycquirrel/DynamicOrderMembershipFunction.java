package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Teaching operator for valid, ordered INSERT/DELETE updates; no duplicate handling yet. */
public class DynamicOrderMembershipFunction extends KeyedCoProcessFunction<
        Integer, Update<Order>, Update<Lineitem>, Update<Order>> {
    private transient ValueState<Order> orderState;
    private transient ValueState<Integer> qualifyingCountState;
    private transient ValueState<Order> contributedOrderState;
    private final OrderDateFilter dateFilter = new OrderDateFilter();

    @Override
    public void open(Configuration parameters) throws Exception {
        orderState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("dynamic-order", Order.class));
        qualifyingCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("dynamic-qualifying-count", Integer.class));
        contributedOrderState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("dynamic-contributed-order", Order.class));
    }

    @Override
    public void processElement1(Update<Order> update, Context context,
                                Collector<Update<Order>> out) throws Exception {
        if (update.getOperation() == Update.Operation.INSERT) {
            orderState.update(update.getData());
        } else if (update.getOperation() == Update.Operation.DELETE) {
            orderState.clear();
        } else {
            throw new IllegalArgumentException("Missing order operation");
        }
        reconcile(out);
    }

    @Override
    public void processElement2(Update<Lineitem> update, Context context,
                                Collector<Update<Order>> out) throws Exception {
        int delta;
        if (update.getOperation() == Update.Operation.INSERT) {
            delta = 1;
        } else if (update.getOperation() == Update.Operation.DELETE) {
            delta = -1;
        } else {
            throw new IllegalArgumentException("Missing lineitem operation");
        }
        Lineitem lineitem = update.getData();
        if (lineitem.getCommitDate().compareTo(lineitem.getReceiptDate()) < 0) {
            Integer storedCount = qualifyingCountState.value();
            int newCount = (storedCount == null ? 0 : storedCount) + delta;
            if (newCount < 0) {
                throw new IllegalStateException("Qualifying count cannot be negative");
            }
            qualifyingCountState.update(newCount);
        }
        reconcile(out);
    }

    private void reconcile(Collector<Update<Order>> out) throws Exception {
        Order current = orderState.value();
        Integer count = qualifyingCountState.value();
        boolean qualifies = current != null && dateFilter.filter(current)
                && count != null && count > 0;
        Order previous = contributedOrderState.value();
        // Keep the previous priority so a retraction always uses its original group.
        if (previous != null && (!qualifies
                || !previous.getPriority().equals(current.getPriority()))) {
            out.collect(new Update<Order>(Update.Operation.DELETE, previous));
            contributedOrderState.clear();
            previous = null;
        }
        if (qualifies && previous == null) {
            out.collect(new Update<Order>(Update.Operation.INSERT, current));
            contributedOrderState.update(current);
        }
    }
}
