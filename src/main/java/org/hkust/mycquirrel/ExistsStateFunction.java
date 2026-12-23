package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class ExistsStateFunction
        extends KeyedProcessFunction<
                Integer,
                Update<Lineitem>,
                String> {

    private transient ValueState<Integer>
            qualifyingCountState;

    private transient ValueState<Boolean>
            existsState;

    @Override
    public void open(Configuration parameters) throws Exception {

        ValueStateDescriptor<Integer> countDescriptor =
                new ValueStateDescriptor<>(
                        "qualifying-count-state",
                        Integer.class
                );

        qualifyingCountState =
                getRuntimeContext().getState(
                        countDescriptor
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
    public void processElement(
            Update<Lineitem> update,
            Context context,
            Collector<String> out) throws Exception {

        Lineitem lineitem = update.getData();

        Integer oldCount =
                qualifyingCountState.value();

        if (oldCount == null) {
            oldCount = 0;
        }

        boolean qualifying =
                lineitem.getCommitDate()
                        .compareTo(
                                lineitem.getReceiptDate()
                        ) < 0;

        Integer newCount = oldCount;

        if (update.getOperation()
                == Update.Operation.INSERT) {

            if (qualifying) {
                newCount = oldCount + 1;
            }
        }

        else if (update.getOperation()
                == Update.Operation.DELETE) {

            if (qualifying) {
                newCount = oldCount - 1;
            }
        }

        qualifyingCountState.update(newCount);

        Boolean oldExists =
                existsState.value();

        if (oldExists == null) {
            oldExists = false;
        }

        boolean newExists = newCount > 0;

        existsState.update(newExists);

        if (!oldExists && newExists) {

            out.collect(
                    "EXISTS INSERT: orderKey="
                    + lineitem.getOrderKey()
            );
        }

        else if (oldExists && !newExists) {

            out.collect(
                    "EXISTS DELETE: orderKey="
                    + lineitem.getOrderKey()
            );
        }

        else {

            out.collect(
                    "EXISTS UNCHANGED: orderKey="
                    + lineitem.getOrderKey()
                    + ", count="
                    + newCount
            );
        }
    }
}
