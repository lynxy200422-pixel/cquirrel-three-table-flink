package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;

/** Reusable Q4 pipeline; supply two update sources and attach your result sink. */
public final class Q4Pipeline {
    private Q4Pipeline() {}

    public static DataStream<String> build(DataStream<Update<Order>> orders,
                                          DataStream<Update<Lineitem>> lineitems) {
        return build(orders, lineitems, new Q4MembershipFunction());
    }

    // Operator injection is used by the local test solely for input acknowledgements.
    static DataStream<String> build(DataStream<Update<Order>> orders,
                                   DataStream<Update<Lineitem>> lineitems,
                                   Q4MembershipFunction membership) {
        return orders.connect(lineitems)
                .keyBy(update -> update.getData().getOrderKey(),
                       update -> update.getData().getOrderKey())
                .process(membership)
                .keyBy(update -> update.getData().getPriority())
                .process(new IncrementalPriorityCounter());
    }
}
