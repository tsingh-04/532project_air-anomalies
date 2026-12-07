"""
Passthrough benchmark for Kafka->Flink->Kafka.
Reads JSON readings from the `aq-readings` topic and writes them to the
'aq-anomalies' unchanged. 
"""

from pyflink.table import EnvironmentSettings, TableEnvironment

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

t_env.execute_sql("""
    CREATE TABLE readings (
        sensor_id      STRING,     -- also the Kafka message key
        event_time     STRING,     -- ISO-8601 UTC, e.g. 2025-01-01T00:00:00Z
        pm25           DOUBLE,     -- PM2.5 in ug/m3 (average of channels A and B)
        latitude       DOUBLE,     -- may be null if a sensor has no location
        longitude      DOUBLE,
        seq            BIGINT,     -- per-sensor sequence number 0,1,2,... within a producer run    
        run_id         BIGINT,     -- identifies the producer run
        produce_ts_ms  BIGINT      -- wall-clock ms when the producer sent it (for latency)
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'aq-readings',
        'properties.bootstrap.servers' = 'kafka:9092',
        'properties.group.id' = 'passthrough',
        'scan.startup.mode' = 'latest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
""")

t_env.execute_sql("""
    CREATE TABLE anomalies (
        sensor_id      STRING,     -- also the Kafka message key
        event_time     STRING,     -- ISO-8601 UTC, e.g. 2025-01-01T00:00:00Z
        pm25           DOUBLE,     -- PM2.5 in ug/m3 (average of channels A and B)
        latitude       DOUBLE,     -- may be null if a sensor has no location
        longitude      DOUBLE,     -- may be null if a sensor has no location
        seq            BIGINT,     -- per-sensor sequence number 0,1,2,... within a producer run
        run_id         BIGINT,     -- identifies the producer run
        produce_ts_ms  BIGINT      -- wall-clock ms when the producer sent it (for latency)
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'aq-anomalies',
        'properties.bootstrap.servers' = 'kafka:9092',
        'value.format' = 'json',
        'key.format' = 'raw',
        'key.fields' = 'sensor_id'  
    )
""")

t_env.execute_sql(
    """INSERT INTO anomalies 
    SELECT 
        sensor_id, 
        event_time, 
        pm25, 
        latitude, 
        longitude, 
        seq, 
        run_id, 
        produce_ts_ms
    FROM readings"""
)
