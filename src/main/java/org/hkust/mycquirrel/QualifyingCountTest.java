package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class QualifyingCountTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Update<Lineitem>> updates =
                env.fromElements(

                        // Order 1: qualifying
                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
                                )
                        ),

                        // Order 1: qualifying
                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        2,
                                        "1993-08-10",
                                        "1993-08-15"
                                )
                        ),

                        // Order 1: non-qualifying
                        new Update<>(
                                Update.Operation.INSERT,
                                new Lineitem(
                                        1,
                                        3,
                                        "1993-08-20",
                                        "1993-08-18"
                                )
                        ),

                        // Delete one qualifying Lineitem
                        new Update<>(
                                Update.Operation.DELETE,
                                new Lineitem(
                                        1,
                                        1,
                                        "1993-08-01",
                                        "1993-08-05"
                                )
                        ),

                        // Delete the last qualifying Lineitem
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
                                new QualifyingCountFunction()
                        );

        result.print();

        env.execute(
                "My Cquirrel - Step 7.4 Qualifying Count Test"
        );
    }
}
