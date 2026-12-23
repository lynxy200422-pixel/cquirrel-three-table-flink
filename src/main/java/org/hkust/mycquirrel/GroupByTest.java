package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class GroupByTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<String> priorities =
                env.fromElements(
                        "1-URGENT",
                        "2-HIGH",
                        "1-URGENT",
                        "3-MEDIUM",
                        "2-HIGH",
                        "1-URGENT"
                );

        DataStream<String> result =
                priorities
                        .keyBy(priority -> priority)
                        .process(
                                new PriorityCounter()
                        );

        result.print();

        env.execute("My Cquirrel - Step 5 GroupBy Test");
    }
}
