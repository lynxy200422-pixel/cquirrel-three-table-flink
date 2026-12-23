package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class PriorityCounter
        extends KeyedProcessFunction<
                String,
                String,
                String> {

    private transient ValueState<Integer> countState;

    @Override
    public void open(Configuration parameters) throws Exception {

        ValueStateDescriptor<Integer> descriptor =
                new ValueStateDescriptor<>(
                        "count-state",
                        Integer.class
                );

        countState =
                getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(
            String priority,
            Context context,
            Collector<String> out) throws Exception {

        Integer currentCount = countState.value();

        if (currentCount == null) {
            currentCount = 0;
        }

        currentCount++;

        countState.update(currentCount);

        out.collect(
                priority
                + " -> "
                + currentCount
        );
    }
}
