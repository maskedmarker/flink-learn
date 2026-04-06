package org.example.learn.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.util.Random;
import java.util.concurrent.TimeUnit;

public class StreamingJobDemo {

    public static void main(String[] args) throws Exception {
        // 设置流处理环境
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 创建一个自定义数据源，生成随机整数
        DataStream<Integer> dataStream = env.addSource(new SourceFunction<Integer>() {

            private volatile boolean running = true;
            private final Random random = new Random();

            @Override
            public void run(SourceContext<Integer> ctx) throws Exception {
                while (running) {
                    // 生成1到100之间的随机整数
                    int randomNumber = random.nextInt(100) + 1;
                    ctx.collect(randomNumber);
                    // 每1秒生成一个数据
                    TimeUnit.SECONDS.sleep(1);
                }
            }

            @Override
            public void cancel() {
                running = false;
            }
        });

        // 处理数据：过滤出大于50的数，并打印
        dataStream
                .filter(value -> value > 50)
                .print();

        // 执行作业
        env.execute("Flink Streaming Demo");
    }
}
