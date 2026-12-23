package org.hkust.mycquirrel;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class StatefulTest {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Record> input =
                env.fromElements(
                        new Record("A", 1),
                        new Record("A", 2),
                        new Record("A", 3),
                        new Record("B", 1),
                        new Record("B", 2)
                );

        DataStream<String> result =
                input
                        .keyBy(record -> record.getKey())
                        .process(new StatefulCounter());

        result.print();

        env.execute("My Cquirrel - Step 2");
    }
}
