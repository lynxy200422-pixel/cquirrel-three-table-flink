package org.hkust.mycquirrel;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Main {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Integer> numbers =
                env.fromElements(1, 2, 3, 4, 5);

        DataStream<Integer> doubled =
                numbers.map(new MapFunction<Integer, Integer>() {

                    @Override
                    public Integer map(Integer value) {
                        return value * 2;
                    }
                });

        doubled.print();

        env.execute("My Cquirrel - Step 1");
    }
}
