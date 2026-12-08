package spendreport;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.Test;
import pm25report.ReadingAnomalySink;
import pm25report.ReadingChangeSink;
import pm25report.ReadingFunctionJob;
import pm25report.ReadingStatsSink;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

            String windowStart = "1793534400000"; // 2026-11-01 12:00 UTC
            String windowEnd = "1793536200000";   // 2026-11-01 12:30 UTC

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

//            assertTrue(logs.stream().anyMatch(
//                    s -> s.contains("ReadingStatsSink")));
//
//            assertTrue(logs.stream().anyMatch(
//                    s -> s.contains("ReadingChangeSink")));
//
//            assertTrue(logs.stream().anyMatch(
//                    s -> s.contains("ReadingAnomalySink")));

        } finally {
            statsLogger.removeAppender(appender);
            changeLogger.removeAppender(appender);
            anomalyLogger.removeAppender(appender);

            appender.stop();
            System.clearProperty("purpleair.data.dir");
        }
    }
}
