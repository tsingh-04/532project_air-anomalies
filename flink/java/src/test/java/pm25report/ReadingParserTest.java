package pm25report;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class ReadingParserTest {

    @Test
    void testValidKafkaReading() throws Exception {
        String json = "{"
                + "\"sensor_id\":\"100001\","
                + "\"event_time\":\"2026-11-01T12:00:00Z\","
                + "\"pm25\":15.5,"
                + "\"seq\":2,"
                + "\"run_id\":123,"
                + "\"produce_ts_ms\":1793534400000"
                + "}";

        Reading reading = ReadingParser.parseKafka(json);

        assertNotNull(reading);
        assertEquals("100001", reading.getSensorId());
        assertEquals(15.5, reading.getPm25());
        assertEquals(
                Instant.parse("2026-11-01T12:00:00Z").toEpochMilli(),
                reading.getTimestamp()
        );
        assertEquals(2L, reading.getSeq());
        assertEquals(123L, reading.getRunId());
        assertEquals(1793534400000L, reading.getProduceTsMs());
    }

    @Test
    void testMalformedJson() throws Exception {
        assertNull(ReadingParser.parseKafka("{invalid json"));
    }

    @Test
    void testMissingFields() throws Exception {
        assertNull(ReadingParser.parseKafka(
                "{\"sensor_id\":\"100001\"}"
        ));
    }

    @Test
    void testStatsToKafkaJson() throws Exception {
        ReadingStats stats = new ReadingStats();
        stats.setSensorId("100001");
        stats.setWindowStart(1793534400000L);
        stats.setWindowEnd(1793536200000L);
        stats.setAverage(40.0);
        stats.setMaximum(50.0);
        stats.setSeq(2L);
        stats.setRunId(123L);
        stats.setProduceTsMs(1793534400000L);

        String result = ReadingParser.statsToKafkaJson(stats);
        JsonNode json = new ObjectMapper().readTree(result);

        assertEquals("100001", json.get("sensor_id").asText());
        assertEquals(1793534400000L, json.get("window_start").asLong());
        assertEquals(1793536200000L, json.get("window_end").asLong());
        assertEquals(40.0, json.get("average").asDouble());
        assertEquals(50.0, json.get("maximum").asDouble());
        assertEquals(2L, json.get("seq").asLong());
        assertEquals(123L, json.get("run_id").asLong());
        assertEquals(1793534400000L, json.get("produce_ts_ms").asLong());
        assertTrue(json.get("is_anomaly").asBoolean());
    }

    @Test
    void testAnomalyThreshold() throws Exception {
        ReadingStats stats = new ReadingStats();
        stats.setSensorId("100001");

        ObjectMapper mapper = new ObjectMapper();

        stats.setAverage(34.0);
        assertFalse(mapper.readTree(
                ReadingParser.statsToKafkaJson(stats)
        ).get("is_anomaly").asBoolean());

        stats.setAverage(35.0);
        assertFalse(mapper.readTree(
                ReadingParser.statsToKafkaJson(stats)
        ).get("is_anomaly").asBoolean());

        stats.setAverage(36.0);
        assertTrue(mapper.readTree(
                ReadingParser.statsToKafkaJson(stats)
        ).get("is_anomaly").asBoolean());
    }
}
