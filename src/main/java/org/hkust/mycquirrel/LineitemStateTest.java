package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class LineitemStateTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Update<Lineitem>> updates =
                env.fromElements(

                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
                                )
                        ),

                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        2,
                                        "1993-08-10",
                                        "1993-08-15"
                                )
                        ),

                        new Update<>(
                                Update.Operation.DELETE,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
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
                                new LineitemStateFunction()
                        );

        result.print();

        env.execute(
                "My Cquirrel - Step 7.3 Lineitem State Test"
        );
    }
}
