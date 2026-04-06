package org.example.learn.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FlinkDemo {

    public static void main(String[] args) throws Exception {

        // 1. 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Source（数据源）
        env.fromElements("hello", "flink", "world")
                // 3. Transformation
                .map(s -> {
                    System.out.println("处理数据: " + s);
                    return s.length();
                })

                // 4. Sink
                .print();

        // 5. 启动作业（非常关键）
        env.execute("Flink Demo Job");
    }
}

