package pm25report;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;

public class ReadingFunctionJob {
    public static void main(String[] args) throws Exception {
        double threshold = 35.0;

        // Set stream execution environment to set job properties and create sources
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        boolean useKafka = args.length > 0
                && args[0].equalsIgnoreCase("kafka");

        DataStream<Reading> readings;

        if (useKafka) {
            readings = ReadingKafkaSource.create(env)
                    .map(ReadingParser::parseKafka)
                    .returns(Reading.class)
                    .name("parse-kafka-readings");
        } else {
            readings = env
                    .addSource(new ReadingSource())
                    .name("readings");
        }

        DataStream<Reading> timestampedReadings = readings
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Reading>forBoundedOutOfOrderness(
                        Duration.ofMinutes(1)
                ).withTimestampAssigner((reading, timestamp) -> reading.getTimestamp())
                .withIdleness(Duration.ofSeconds(30)))
                .name("timestamped-readings");

        // Compute rolling averages and maximum
        DataStream<ReadingStats> stats = timestampedReadings
                .keyBy(Reading::getSensorId)
                .window(SlidingEventTimeWindows.of(
                        Time.minutes(30),
                        Time.minutes(10)
                ))
                .process(new ReadingStatsFunction())
                .name("rolling-stats");
        if (useKafka) {
            stats.map(ReadingParser::statsToKafkaJson)
                    .sinkTo(ReadingKafkaSink.create())
                    .name("Kafka Statistics Output");
        }

        // Detect anomalies
        DataStream<ReadingStats> anomalies = stats
                .filter(stat -> stat.getAverage() > threshold)
                .name("anomalies");


        // Compute change between consecutive readings
        DataStream<ReadingChange> changes = timestampedReadings
                .keyBy(Reading::getSensorId)
                .process(new ReadingChangeFunction())
                .name("reading-changes");

        // Log results with modified sinks
        stats
                .addSink(new ReadingStatsSink())
                .name("log-stats");
        anomalies
                .addSink(new ReadingAnomalySink())
                .name("log-anomalies");
        changes
                .addSink(new ReadingChangeSink())
                .name("log-changes");


//        readings.print("Raw Readings");
//        stats.print("Rolling Stats");
//        changes.print("Reading Changes");
//        anomalies.print("PM2.5 Anomalies");

        // Trigger execution of the job
        env.execute("PurpleAir Streaming Analysis");
    }
}
