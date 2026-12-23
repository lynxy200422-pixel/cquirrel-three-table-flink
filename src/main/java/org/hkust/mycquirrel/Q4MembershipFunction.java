package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/** Q4-specific keyed maintenance. INSERT is upsert; DELETE is by identity.
 * Missing DELETE is a no-op. Lineitems are retained when their order is deleted.
 */
public class Q4MembershipFunction extends KeyedCoProcessFunction<
        Integer, Update<Order>, Update<Lineitem>, Update<Order>> {
    private transient ValueState<Order> orderState;
    private transient MapState<Integer, Lineitem> lineitemState;
    private transient ValueState<Integer> qualifyingCountState;
    private transient ValueState<Order> contributedOrderState;
    private final OrderDateFilter dateFilter = new OrderDateFilter();

    @Override
    public void open(Configuration parameters) throws Exception {
        orderState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("q4-order", Order.class));
        lineitemState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("q4-lineitems", Integer.class, Lineitem.class));
        qualifyingCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("q4-qualifying-count", Integer.class));
        contributedOrderState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("q4-contributed-order", Order.class));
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

    private static int contribution(Lineitem item) {
        return item != null && item.getCommitDate()
                .compareTo(item.getReceiptDate()) < 0 ? 1 : 0;
    }

    @Override
    public void processElement2(Update<Lineitem> update, Context context,
                                Collector<Update<Order>> out) throws Exception {
        Lineitem incoming = update.getData();
        int lineNumber = incoming.getLineNumber();
        Lineitem previous = lineitemState.get(lineNumber);
        int difference;
        if (update.getOperation() == Update.Operation.INSERT) {
            difference = contribution(incoming) - contribution(previous);
            lineitemState.put(lineNumber, incoming);
        } else if (update.getOperation() == Update.Operation.DELETE) {
            difference = -contribution(previous);
            lineitemState.remove(lineNumber);
        } else {
            throw new IllegalArgumentException("Missing lineitem operation");
        }
        Integer storedCount = qualifyingCountState.value();
        int newCount = (storedCount == null ? 0 : storedCount) + difference;
        if (newCount < 0) throw new IllegalStateException("Negative qualifying count");
        if (newCount == 0) qualifyingCountState.clear();
        else qualifyingCountState.update(newCount);
        reconcile(out);
    }

    private void reconcile(Collector<Update<Order>> out) throws Exception {
        Order current = orderState.value();
        Integer count = qualifyingCountState.value();
        boolean qualifies = current != null && dateFilter.filter(current)
                && count != null && count > 0;
        Order previous = contributedOrderState.value();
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
