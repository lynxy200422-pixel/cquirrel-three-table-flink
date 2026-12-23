package org.hkust.mycquirrel;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class ExistsStateTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Update<Lineitem>> updates =
                env.fromElements(

                        // 0 -> 1
                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
                                )
                        ),

                        // 1 -> 2
                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        2,
                                        "1993-08-10",
                                        "1993-08-15"
                                )
                        ),

                        // 2 -> 1
                        new Update<>(
                                Update.Operation.DELETE,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
                                )
                        ),

                        // 1 -> 0
                        new Update<>(
                                Update.Operation.DELETE,
                                new Lineitem(
                                        1,
                                        2,
                                        "1993-08-10",
                                        "1993-08-15"
                                )
                        )
                );

        DataStream<String> result =
                updates
                        .keyBy(
                                update ->
                                        update.getData()
                                                .getOrderKey()
                        )
                        .process(
                                new ExistsStateFunction()
                        );

        result.print();

        env.execute(
                "My Cquirrel - Step 7.5 EXISTS Test"
        );
    }
}
