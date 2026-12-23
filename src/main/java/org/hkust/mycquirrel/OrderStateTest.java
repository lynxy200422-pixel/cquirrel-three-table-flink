package org.hkust.mycquirrel;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class OrderStateTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Update<Order>> updates =
                env.fromElements(

                        new Update<>(
                                Update.Operation.INSERT,
                                new Order(
                                        1,
                                        "1-URGENT",
                                        "1993-08-01"
                                )
                        ),

                        new Update<>(
                                Update.Operation.INSERT,
                                new Order(
                                        2,
                                        "2-HIGH",
                                        "1993-08-15"
                                )
                        ),

                        new Update<>(
                                Update.Operation.DELETE,
                                new Order(
                                        1,
                                        "1-URGENT",
                                        "1993-08-01"
                                )
                        )
                );

        DataStream<String> result =
                updates
                        .keyBy(update -> "ALL")
                        .process(
                                new OrderStateFunction()
                        );

        result.print();

        env.execute(
                "My Cquirrel - Step 7.2 Order State Test"
        );
    }
}
