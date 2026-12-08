package pm25report;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class ReadingKafkaSource {
    public static DataStream<String> create(StreamExecutionEnvironment env) {
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(
                        System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
                )
                .setTopics("aq-readings")
                .setGroupId("purpleair-flink")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        return env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Readings"
        );
    }
}
