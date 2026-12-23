package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class JoinTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Order> orders =
                env.fromElements(
                        new Order(1, "1-URGENT"),
                        new Order(2, "2-HIGH")
                );

        DataStream<Lineitem> lineitems =
                env.fromElements(
                        // Order 1: qualifying
                        new Lineitem(
                                1,
                                1,
                                "1993-08-01",
                                "1993-08-05"
                        ),

                        // Order 1: qualifying again
                        new Lineitem(
                                1,
                                2,
                                "1993-08-10",
                                "1993-08-15"
                        ),

                        // Order 1: NOT qualifying
                        new Lineitem(
                                1,
                                3,
                                "1993-08-20",
                                "1993-08-18"
                        ),

                        // Order 2: NOT qualifying
                        new Lineitem(
                                2,
                                1,
                                "1993-08-20",
                                "1993-08-18"
                        )
                );

        DataStream<String> result =
                orders
                        .connect(lineitems)
                        .keyBy(
                                order -> order.getOrderKey(),
                                lineitem -> lineitem.getOrderKey()
                        )
                        .process(
                                new StreamingJoinFunction()
                        );

        result.print();

        env.execute("My Cquirrel - Step 4 EXISTS Test");
    }
}
