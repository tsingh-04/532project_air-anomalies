package pm25report;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReadingWatermarkTest {

    @Test
    void testOutOfOrderWatermark() {
        WatermarkGenerator<Reading> generator =
                WatermarkStrategy.<Reading>forBoundedOutOfOrderness(
                        Duration.ofMinutes(1)
                ).createWatermarkGenerator(null);

        List<Long> watermarks = new ArrayList<>();

        WatermarkOutput output = new WatermarkOutput() {
            @Override
            public void emitWatermark(Watermark watermark) {
                watermarks.add(watermark.getTimestamp());
            }

            @Override
            public void markIdle() {
            }

            @Override
            public void markActive() {
            }
        };

        Reading reading = new Reading();

        generator.onEvent(reading, 120000L, output);
        generator.onPeriodicEmit(output);

        assertEquals(59999L, watermarks.get(0).longValue());

        // Receive an older reading.
        generator.onEvent(reading, 90000L, output);
        generator.onPeriodicEmit(output);

        // The watermark should not move backwards.
        assertEquals(59999L, watermarks.get(1).longValue());

        // Receive a newer reading.
        generator.onEvent(reading, 180000L, output);
        generator.onPeriodicEmit(output);

        assertEquals(119999L, watermarks.get(2).longValue());
    }
}