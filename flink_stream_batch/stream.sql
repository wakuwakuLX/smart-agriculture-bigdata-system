-- Smart Agriculture - Flink SQL Stream Processing
-- Real-time data cleaning and alerting

-- ============================================================================
-- 1. Environment Setup
-- ============================================================================

-- Set streaming mode
SET execution.runtime-mode = streaming;

-- Set checkpointing for fault tolerance
SET pipeline.checkpointing.interval = 30 sec;

-- Set watermark for handling late data
SET table.exec.source.cdc-events-duality = true;

-- ============================================================================
-- 2. Create Kafka Source Table
-- ============================================================================

CREATE TABLE sensor_kafka_source (
    sensor_id STRING,
    timestamp STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE,
    event_time AS TO_TIMESTAMP(timestamp),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECONDS
) WITH (
    'connector' = 'kafka',
    'topic' = 'sensor_data',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'flink_stream_consumer',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false',
    'scan.startup.mode' = 'latest-offset'
);

-- ============================================================================
-- 3. Create Cleaned Data View (Data Validation)
-- ============================================================================

CREATE VIEW cleaned_sensor_data AS
SELECT 
    sensor_id,
    timestamp,
    temperature,
    humidity,
    light_intensity,
    event_time
FROM sensor_kafka_source
WHERE temperature BETWEEN -20 AND 50
  AND humidity BETWEEN 0 AND 100
  AND light_intensity BETWEEN 0 AND 15000;

-- ============================================================================
-- 4. Create Alert Table (Kafka Sink)
-- ============================================================================

CREATE TABLE temperature_alerts (
    sensor_id STRING,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    avg_temperature DOUBLE,
    min_temperature DOUBLE,
    max_temperature DOUBLE,
    alert_type STRING,
    alert_time TIMESTAMP,
    PRIMARY KEY (sensor_id, window_start) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'temperature_alerts',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'alert_consumer',
    'format' = 'json'
);

-- ============================================================================
-- 5. Create Statistics Table (Print to Console)
-- ============================================================================

CREATE TABLE realtime_stats (
    sensor_id STRING,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    avg_temperature DOUBLE,
    avg_humidity DOUBLE,
    avg_light_intensity DOUBLE,
    record_count BIGINT,
    window_id STRING
) WITH (
    'connector' = 'print'
);

-- ============================================================================
-- 6. Real-time Temperature Alert Processing
-- ============================================================================

-- Tumbling window for 5-minute temperature alerts
INSERT INTO temperature_alerts
SELECT 
    sensor_id,
    TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '5' MINUTE) AS window_end,
    AVG(temperature) AS avg_temperature,
    MIN(temperature) AS min_temperature,
    MAX(temperature) AS max_temperature,
    CASE 
        WHEN AVG(temperature) > 35 THEN 'HIGH_TEMP_ALERT'
        WHEN AVG(temperature) < 5 THEN 'LOW_TEMP_ALERT'
        ELSE 'NORMAL'
    END AS alert_type,
    CURRENT_TIMESTAMP AS alert_time
FROM cleaned_sensor_data
GROUP BY sensor_id, TUMBLE(event_time, INTERVAL '5' MINUTE)
HAVING AVG(temperature) > 35 OR AVG(temperature) < 5;

-- ============================================================================
-- 7. Real-time Statistics (1-minute Window)
-- ============================================================================

INSERT INTO realtime_stats
SELECT 
    sensor_id,
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' MINUTE) AS window_end,
    AVG(temperature) AS avg_temperature,
    AVG(humidity) AS avg_humidity,
    AVG(light_intensity) AS avg_light_intensity,
    COUNT(*) AS record_count,
    CONCAT(sensor_id, '_', CAST(TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS STRING)) AS window_id
FROM cleaned_sensor_data
GROUP BY sensor_id, TUMBLE(event_time, INTERVAL '1' MINUTE);

-- ============================================================================
-- 8. Humidity Alert Processing
-- ============================================================================

CREATE TABLE humidity_alerts (
    sensor_id STRING,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    avg_humidity DOUBLE,
    alert_type STRING,
    alert_time TIMESTAMP,
    PRIMARY KEY (sensor_id, window_start) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'humidity_alerts',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

INSERT INTO humidity_alerts
SELECT 
    sensor_id,
    TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '5' MINUTE) AS window_end,
    AVG(humidity) AS avg_humidity,
    CASE 
        WHEN AVG(humidity) > 90 THEN 'HIGH_HUMIDITY_ALERT'
        WHEN AVG(humidity) < 20 THEN 'LOW_HUMIDITY_ALERT'
        ELSE 'NORMAL'
    END AS alert_type,
    CURRENT_TIMESTAMP AS alert_time
FROM cleaned_sensor_data
GROUP BY sensor_id, TUMBLE(event_time, INTERVAL '5' MINUTE)
HAVING AVG(humidity) > 90 OR AVG(humidity) < 20;

-- ============================================================================
-- 9. Sliding Window for Anomaly Detection
-- ============================================================================

-- Sliding window for detecting rapid temperature changes
CREATE TABLE temp_change_alerts (
    sensor_id STRING,
    event_time TIMESTAMP,
    current_temp DOUBLE,
    previous_temp DOUBLE,
    temp_change DOUBLE,
    alert_type STRING,
    PRIMARY KEY (sensor_id, event_time) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'temp_change_alerts',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

-- Note: This requires using DataStream API or LAG function in SQL
-- Simplified version using session windows
INSERT INTO temp_change_alerts
SELECT 
    sensor_id,
    event_time,
    temperature AS current_temp,
    LAG(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time) AS previous_temp,
    temperature - LAG(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time) AS temp_change,
    CASE 
        WHEN ABS(temperature - LAG(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time)) > 10 
        THEN 'RAPID_CHANGE_ALERT'
        ELSE 'NORMAL'
    END AS alert_type
FROM cleaned_sensor_data
WHERE LAG(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time) IS NOT NULL;

-- ============================================================================
-- 10. Query Examples (For Testing)
-- ============================================================================

-- Query cleaned data
SELECT * FROM cleaned_sensor_data LIMIT 10;

-- Query temperature alerts
SELECT 
    sensor_id,
    window_start,
    window_end,
    avg_temperature,
    alert_type
FROM temperature_alerts
WHERE alert_type != 'NORMAL'
ORDER BY window_start DESC;

-- Query realtime statistics
SELECT 
    sensor_id,
    window_start,
    avg_temperature,
    avg_humidity,
    record_count
FROM realtime_stats
ORDER BY window_start DESC, sensor_id;

-- ============================================================================
-- 11. Monitoring Queries
-- ============================================================================

-- Show current processing rate
SELECT 
    sensor_id,
    COUNT(*) as record_count,
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) as window
FROM cleaned_sensor_data
GROUP BY sensor_id, TUMBLE(event_time, INTERVAL '1' MINUTE);

-- Show alert summary
SELECT 
    alert_type,
    COUNT(*) as alert_count,
    TUMBLE_START(window_start, INTERVAL '5' MINUTE) as window
FROM temperature_alerts
GROUP BY alert_type, TUMBLE(window_start, INTERVAL '5' MINUTE);

-- ============================================================================
-- How to Run:
-- ============================================================================
-- 1. Start Kafka and create topics:
--    kafka-topics.sh --create --topic sensor_data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
--    kafka-topics.sh --create --topic temperature_alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
--
-- 2. Start Flink SQL Client:
--    bin/sql-client.sh embedded
--
-- 3. Execute this script:
--    SET 'execution.runtime-mode' = 'streaming';
--    SOURCE 'stream.sql';
--
-- 4. Start the generator:
--    python generator.py
--
-- 5. Monitor alerts in Kafka:
--    kafka-console-consumer.sh --topic temperature_alerts --from-beginning --bootstrap-server localhost:9092
