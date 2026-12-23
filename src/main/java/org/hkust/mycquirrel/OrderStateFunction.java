package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class OrderStateFunction
        extends KeyedProcessFunction<
                String,
                Update<Order>,
                String> {

    private transient MapState<Integer, Order> orderState;

    @Override
    public void open(Configuration parameters) throws Exception {

        MapStateDescriptor<Integer, Order> descriptor =
                new MapStateDescriptor<>(
                        "order-state",
                        Integer.class,
                        Order.class
                );

        orderState =
                getRuntimeContext().getMapState(descriptor);
    }

    @Override
    public void processElement(
            Update<Order> update,
            Context context,
            Collector<String> out) throws Exception {

        Order order = update.getData();

        if (update.getOperation()
                == Update.Operation.INSERT) {

            orderState.put(
                    order.getOrderKey(),
                    order
            );

            out.collect(
                    "INSERTED: "
                    + order.getOrderKey()
                    + ", state="
                    + orderState.get(
                            order.getOrderKey()
                    )
            );
        }

        else if (update.getOperation()
                == Update.Operation.DELETE) {

            orderState.remove(
                    order.getOrderKey()
            );

            out.collect(
                    "DELETED: "
                    + order.getOrderKey()
                    + ", exists="
                    + orderState.contains(
                            order.getOrderKey()
                    )
            );
        }
    }
}
