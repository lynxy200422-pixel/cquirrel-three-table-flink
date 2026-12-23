package org.hkust.mycquirrel;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class LineitemStateFunction
        extends KeyedProcessFunction<
                Integer,
                Update<Lineitem>,
                String> {

    private transient MapState<Integer, Lineitem> lineitemState;

    @Override
    public void open(Configuration parameters) throws Exception {

        MapStateDescriptor<Integer, Lineitem> descriptor =
                new MapStateDescriptor<>(
                        "lineitem-state",
                        Integer.class,
                        Lineitem.class
                );

        lineitemState =
                getRuntimeContext().getMapState(
                        descriptor
                );
    }

    @Override
    public void processElement(
            Update<Lineitem> update,
            Context context,
            Collector<String> out) throws Exception {

        Lineitem lineitem = update.getData();

        if (update.getOperation()
                == Update.Operation.INSERT) {

            lineitemState.put(
                    lineitem.getLineNumber(),
                    lineitem
            );

            out.collect(
                    "INSERTED: "
                    + lineitem
            );
        }

        else if (update.getOperation()
                == Update.Operation.DELETE) {

            lineitemState.remove(
                    lineitem.getLineNumber()
            );

            out.collect(
                    "DELETED: "
                    + lineitem
            );
        }
    }
}
