package pm25report;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ReadingFunctionJobTest {

    @Test
    void testPipeline() throws Exception {

        System.setProperty(
                "purpleair.data.dir",
                "src/test/resources/test_data"
        );

        Configurator.setLevel(
                "pm25report.ReadingStatsSink",
                Level.INFO
        );

        Configurator.setLevel(
                "pm25report.ReadingChangeSink",
                Level.INFO
        );

        Configurator.setLevel(
                "pm25report.ReadingAnomalySink",
                Level.WARN
        );

        TestLogAppender appender = new TestLogAppender();
        appender.start();

        Logger statsLogger = (Logger) LogManager.getLogger(
                ReadingStatsSink.class);

        Logger changeLogger = (Logger) LogManager.getLogger(
                ReadingChangeSink.class);

        Logger anomalyLogger = (Logger) LogManager.getLogger(
                ReadingAnomalySink.class);

        statsLogger.addAppender(appender);
        changeLogger.addAppender(appender);
        anomalyLogger.addAppender(appender);

        try {
            ReadingFunctionJob.main(new String[]{});

            List<String> logs = appender.getMessages();
            logs.stream()
                    .filter(s -> s.contains("ReadingChangeSink"));
//                    .forEach(System.out::println);

            String windowStart = "1793534400000"; // 2026-11-01 12:00 UTC
            String windowEnd = "1793536200000";   // 2026-11-01 12:30 UTC

            // Verify rolling averages and maximums for both sensors
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingStatsSink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("windowStart=" + windowStart) &&
                            s.contains("windowEnd=" + windowEnd) &&
                            s.contains("average=13.333") &&
                            s.contains("maximum=20.0")
            ));

            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingStatsSink") &&
                            s.contains("sensorId=100002,") &&
                            s.contains("windowStart=" + windowStart) &&
                            s.contains("windowEnd=" + windowEnd) &&
                            s.contains("average=38.333") &&
                            s.contains("maximum=60.0")
            ));

            // Verify anomaly detection for windows above and below the threshold
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingAnomalySink") &&
                            s.contains("sensorId=100002,") &&
                            s.contains("windowStart=" + windowStart)
            ));

            assertFalse(logs.stream().anyMatch(s ->
                    s.contains("ReadingAnomalySink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("windowStart=1793534400000") &&
                            s.contains("windowEnd=1793536200000")
            ));

            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingAnomalySink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("windowStart=1793536200000") &&
                            s.contains("average=45.0")
            ));

            // Each sensor has five readings and should produce four changes.
            assertEquals(8, logs.stream()
                    .filter(s -> s.contains("ReadingChangeSink"))
                    .count());

            // Sensor 100001: increase
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingChangeSink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("timestamp=1793535000000") &&
                            s.contains("change=10.0,")
            ));

            // Sensor 100001: decrease
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingChangeSink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("timestamp=1793535600000") &&
                            s.contains("change=-10.0,")
            ));

            // Sensor 100002: decrease
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingChangeSink") &&
                            s.contains("sensorId=100002,") &&
                            s.contains("timestamp=1793535000000") &&
                            s.contains("change=-25.0,")
            ));

            // Sensor 100002: increase
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingChangeSink") &&
                            s.contains("sensorId=100002,") &&
                            s.contains("timestamp=1793536800000") &&
                            s.contains("change=10.0,")
            ));

            // Neither sensor should produce a change for its first reading.
            assertFalse(logs.stream().anyMatch(s ->
                    s.contains("ReadingChangeSink") &&
                            s.contains("timestamp=1793534400000")
            ));

            // Window: 12:10 - 12:40
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingStatsSink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("windowStart=1793535000000") &&
                            s.contains("windowEnd=1793536800000") &&
                            s.contains("average=23.333") &&
                            s.contains("maximum=40.0")
            ));

            // Window: 12:20 - 12:50
            assertTrue(logs.stream().anyMatch(s ->
                    s.contains("ReadingStatsSink") &&
                            s.contains("sensorId=100001,") &&
                            s.contains("windowStart=1793535600000") &&
                            s.contains("windowEnd=1793537400000") &&
                            s.contains("average=33.333") &&
                            s.contains("maximum=50.0")
            ));

        } finally {
            statsLogger.removeAppender(appender);
            changeLogger.removeAppender(appender);
            anomalyLogger.removeAppender(appender);

            appender.stop();
            System.clearProperty("purpleair.data.dir");
        }
    }
}
