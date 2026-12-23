package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class OrderFilterTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Order> orders =
                env.fromElements(
                        new Order(
                                1,
                                "1-URGENT",
                                "1993-06-30"
                        ),

                        new Order(
                                2,
                                "2-HIGH",
                                "1993-07-01"
                        ),

                        new Order(
                                3,
                                "3-MEDIUM",
                                "1993-08-15"
                        ),

                        new Order(
                                4,
                                "4-NOT SPECIFIED",
                                "1993-09-30"
                        ),

                        new Order(
                                5,
                                "5-LOW",
                                "1993-10-01"
                        )
                );

        DataStream<Order> filteredOrders =
                orders.filter(
                        new OrderDateFilter()
                );

        filteredOrders.print();

        env.execute(
                "My Cquirrel - Step 6.1 Order Date Filter"
        );
    }
}
