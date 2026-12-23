package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Consumes membership transitions of qualifying orders, not raw lineitems. */
public class IncrementalPriorityCounter
        extends KeyedProcessFunction<String, Update<Order>, String> {

    private transient ValueState<Integer> countState;

    @Override
    public void open(Configuration parameters) throws Exception {
        countState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("incremental-priority-count", Integer.class));
    }

    @Override
    public void processElement(Update<Order> update, Context context,
                               Collector<String> out) throws Exception {
        Integer storedCount = countState.value();
        int currentCount = storedCount == null ? 0 : storedCount;
        int delta;
        if (update.getOperation() == Update.Operation.INSERT) {
            delta = 1;
        } else if (update.getOperation() == Update.Operation.DELETE) {
            delta = -1;
        } else {
            throw new IllegalArgumentException("Missing membership operation");
        }
        int newCount = currentCount + delta;
        if (newCount < 0) {
            throw new IllegalStateException("Priority count cannot be negative");
        }
        countState.update(newCount);
        out.collect(update.getData().getPriority() + " -> " + newCount);
    }
}
