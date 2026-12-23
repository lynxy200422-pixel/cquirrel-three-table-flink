package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class QualifyingCountFunction
        extends KeyedProcessFunction<
                Integer,
                Update<Lineitem>,
                String> {

    private transient ValueState<Integer>
            qualifyingCountState;

    @Override
    public void open(Configuration parameters) throws Exception {

        ValueStateDescriptor<Integer> descriptor =
                new ValueStateDescriptor<>(
                        "qualifying-count-state",
                        Integer.class
                );

        qualifyingCountState =
                getRuntimeContext().getState(
                        descriptor
                );
    }

    @Override
    public void processElement(
            Update<Lineitem> update,
            Context context,
            Collector<String> out) throws Exception {

        Lineitem lineitem = update.getData();

        Integer currentCount =
                qualifyingCountState.value();

        if (currentCount == null) {
            currentCount = 0;
        }

        boolean qualifying =
                lineitem.getCommitDate()
                        .compareTo(
                                lineitem.getReceiptDate()
                        ) < 0;

        if (update.getOperation()
                == Update.Operation.INSERT) {

            if (qualifying) {
                currentCount++;
            }
        }

        else if (update.getOperation()
                == Update.Operation.DELETE) {

            if (qualifying) {
                currentCount--;
            }
        }

        qualifyingCountState.update(currentCount);

        out.collect(
                "orderKey="
                + lineitem.getOrderKey()
                + ", qualifyingCount="
                + currentCount
        );
    }
}

