-- Smart Agriculture - Hive to HBase Integration
-- Map Hive tables to HBase for real-time query

-- ============================================================================
-- 1. Create HBase Table (Run this in HBase shell first)
-- ============================================================================

-- In HBase shell:
-- create 'sensor_realtime', 'cf'
-- create 'sensor_stats', 'cf'
-- create 'sensor_alerts', 'cf'

-- ============================================================================
-- 2. Create Hive Table Mapping to HBase - Raw Sensor Data
-- ============================================================================

DROP TABLE IF EXISTS sensor_realtime_hbase;

CREATE EXTERNAL TABLE sensor_realtime_hbase (
    rowkey STRING,
    sensor_id STRING,
    event_time STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
    "hbase.columns.mapping" = ":key,cf:sensor_id,cf:event_time,cf:temperature,cf:humidity,cf:light_intensity"
)
TBLPROPERTIES (
    "hbase.table.name" = "sensor_realtime",
    "hbase.mapred.output.outputtable" = "sensor_realtime"
);

-- ============================================================================
-- 3. Create Hive Table Mapping to HBase - Statistics
-- ============================================================================

DROP TABLE IF EXISTS sensor_stats_hbase;

CREATE EXTERNAL TABLE sensor_stats_hbase (
    rowkey STRING,
    sensor_id STRING,
    dt STRING,
    hour STRING,
    avg_temp DOUBLE,
    avg_humidity DOUBLE,
    avg_light DOUBLE
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
    "hbase.columns.mapping" = ":key,cf:sensor_id,cf:dt,cf:hour,cf:avg_temp,cf:avg_humidity,cf:avg_light"
)
TBLPROPERTIES (
    "hbase.table.name" = "sensor_stats",
    "hbase.mapred.output.outputtable" = "sensor_stats"
);

-- ============================================================================
-- 4. Create Hive Table Mapping to HBase - Alerts
-- ============================================================================

DROP TABLE IF EXISTS sensor_alerts_hbase;

CREATE EXTERNAL TABLE sensor_alerts_hbase (
    rowkey STRING,
    sensor_id STRING,
    alert_type STRING,
    dt STRING,
    hour STRING,
    value DOUBLE,
    alert_time STRING
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
    "hbase.columns.mapping" = ":key,cf:sensor_id,cf:alert_type,cf:dt,cf:hour,cf:value,cf:alert_time"
)
TBLPROPERTIES (
    "hbase.table.name" = "sensor_alerts",
    "hbase.mapred.output.outputtable" = "sensor_alerts"
);

-- ============================================================================
-- 5. Export Real-time Data to HBase
-- ============================================================================

-- Export latest sensor data to HBase
INSERT INTO TABLE sensor_realtime_hbase
SELECT 
    CONCAT(sensor_id, '_', event_time) AS rowkey,
    sensor_id,
    event_time,
    temperature,
    humidity,
    light_intensity
FROM sensor_data_cleaned
WHERE dt = '2026-05-09';

-- ============================================================================
-- 6. Export Statistics to HBase
-- ============================================================================

-- Export hourly statistics to HBase
INSERT INTO TABLE sensor_stats_hbase
SELECT 
    CONCAT(sensor_id, '_', dt, '_', hour) AS rowkey,
    sensor_id,
    dt,
    hour,
    temp_avg,
    humidity_avg,
    light_avg
FROM sensor_hourly_stats
WHERE dt = '2026-05-09';

-- ============================================================================
-- 7. Export Alerts to HBase
-- ============================================================================

-- Export temperature alerts to HBase
INSERT INTO TABLE sensor_alerts_hbase
SELECT 
    CONCAT(sensor_id, '_', dt, '_', hour, '_temp') AS rowkey,
    sensor_id,
    'TEMPERATURE' AS alert_type,
    dt,
    hour,
    temp_avg AS value,
    FROM_UNIXTIME(UNIX_TIMESTAMP()) AS alert_time
FROM sensor_hourly_stats
WHERE dt = '2026-05-09'
  AND (temp_avg > 35 OR temp_avg < 5);

-- Export humidity alerts to HBase
INSERT INTO TABLE sensor_alerts_hbase
SELECT 
    CONCAT(sensor_id, '_', dt, '_', hour, '_humidity') AS rowkey,
    sensor_id,
    'HUMIDITY' AS alert_type,
    dt,
    hour,
    humidity_avg AS value,
    FROM_UNIXTIME(UNIX_TIMESTAMP()) AS alert_time
FROM sensor_hourly_stats
WHERE dt = '2026-05-09'
  AND (humidity_avg > 90 OR humidity_avg < 20);

-- ============================================================================
-- 8. Query Examples from HBase via Hive
-- ============================================================================

-- Get latest reading for each sensor
SELECT * FROM sensor_realtime_hbase 
WHERE rowkey LIKE 'sensor_001%'
ORDER BY event_time DESC
LIMIT 1;

-- Get temperature alerts
SELECT * FROM sensor_alerts_hbase 
WHERE alert_type = 'TEMPERATURE'
ORDER BY alert_time DESC;

-- Get statistics for a specific sensor
SELECT * FROM sensor_stats_hbase
WHERE rowkey LIKE 'sensor_001_2026-05-09%'
ORDER BY hour;

-- ============================================================================
-- 9. Verification Queries
-- ============================================================================

-- Check data in HBase tables
SELECT COUNT(*) FROM sensor_realtime_hbase;
SELECT COUNT(*) FROM sensor_stats_hbase;
SELECT COUNT(*) FROM sensor_alerts_hbase;

-- Show sample data
SELECT * FROM sensor_realtime_hbase LIMIT 5;
SELECT * FROM sensor_stats_hbase LIMIT 5;
SELECT * FROM sensor_alerts_hbase LIMIT 5;
