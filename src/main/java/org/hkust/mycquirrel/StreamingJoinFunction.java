package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public class StreamingJoinFunction
        extends KeyedCoProcessFunction<
                Integer,
                Order,
                Lineitem,
                String> {

    private transient ValueState<Order> orderState;

    private transient ListState<Lineitem> lineitemState;

    private transient ValueState<Boolean> existsState;

    @Override
    public void open(Configuration parameters) throws Exception {

        ValueStateDescriptor<Order> orderDescriptor =
                new ValueStateDescriptor<>(
                        "order-state",
                        Order.class
                );

        orderState =
                getRuntimeContext().getState(orderDescriptor);

        ListStateDescriptor<Lineitem> lineitemDescriptor =
                new ListStateDescriptor<>(
                        "lineitem-state",
                        Lineitem.class
                );

        lineitemState =
                getRuntimeContext().getListState(
                        lineitemDescriptor
                );

        ValueStateDescriptor<Boolean> existsDescriptor =
                new ValueStateDescriptor<>(
                        "exists-state",
                        Boolean.class
                );

        existsState =
                getRuntimeContext().getState(
                        existsDescriptor
                );
    }

    @Override
    public void processElement1(
            Order order,
            Context context,
            Collector<String> out) throws Exception {

        orderState.update(order);

        Boolean exists = existsState.value();

        if (Boolean.TRUE.equals(exists)) {

            out.collect(
                    "EXISTS: orderKey="
                    + order.getOrderKey()
                    + ", priority="
                    + order.getPriority()
            );
        }

        for (Lineitem lineitem : lineitemState.get()) {

            if (lineitem.getCommitDate()
                    .compareTo(lineitem.getReceiptDate()) < 0) {

                if (!Boolean.TRUE.equals(exists)) {

                    existsState.update(true);

                    out.collect(
                            "EXISTS: orderKey="
                            + order.getOrderKey()
                            + ", priority="
                            + order.getPriority()
                    );
                }

                break;
            }
        }
    }

    @Override
    public void processElement2(
            Lineitem lineitem,
            Context context,
            Collector<String> out) throws Exception {

        lineitemState.add(lineitem);

        if (lineitem.getCommitDate()
                .compareTo(lineitem.getReceiptDate()) >= 0) {

            return;
        }

        Order order = orderState.value();

        if (order != null) {

            Boolean exists = existsState.value();

            if (!Boolean.TRUE.equals(exists)) {

                existsState.update(true);

                out.collect(
                        "EXISTS: orderKey="
                        + order.getOrderKey()
                        + ", priority="
                        + order.getPriority()
                );
            }
        }
    }
}
