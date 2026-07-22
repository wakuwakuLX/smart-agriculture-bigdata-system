-- Smart Agriculture - Flink SQL Batch Processing
-- Historical data offline analysis

-- ============================================================================
-- 1. Environment Setup
-- ============================================================================

-- Set batch mode for historical data processing
SET execution.runtime-mode = batch;

-- Set parallelism
SET parallelism.default = 4;

-- Configure shuffle mode for batch
SET execution.batch.shuffle-mode = ALL_EDGES_Partitioned;

-- ============================================================================
-- 2. Create Filesystem Source Table (Historical Data)
-- ============================================================================

CREATE TABLE sensor_file_source (
    sensor_id STRING,
    timestamp STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE,
    event_time TIMESTAMP(3),
    dt STRING,
    hour STRING
) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://localhost:9000/data/clean/',
    'format' = 'csv',
    'csv.field-delimiter' = ',',
    'csv.ignore-parse-errors' = 'true',
    'csv.null-literal' = ''
);

-- Alternative: Create table for local filesystem
CREATE TABLE sensor_local_source (
    sensor_id STRING,
    timestamp STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE,
    event_time TIMESTAMP(3),
    dt STRING,
    hour STRING
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///path/to/data/clean/',
    'format' = 'csv',
    'csv.field-delimiter' = ',',
    'csv.ignore-parse-errors' = 'true'
);

-- ============================================================================
-- 3. Create Hive Catalog (Optional)
-- ============================================================================

CREATE CATALOG hive_catalog WITH (
    'type' = 'hive',
    'hive-conf-dir' = '/path/to/hive-site.xml',
    'hive-version' = '3.1.2'
);

USE CATALOG hive_catalog;

-- Use default database
USE default;

-- ============================================================================
-- 4. Create Cleaned Data View (Data Validation)
-- ============================================================================

CREATE VIEW cleaned_historical_data AS
SELECT 
    sensor_id,
    timestamp,
    temperature,
    humidity,
    light_intensity,
    event_time,
    dt,
    hour
FROM sensor_file_source
WHERE temperature BETWEEN -20 AND 50
  AND humidity BETWEEN 0 AND 100
  AND light_intensity BETWEEN 0 AND 15000
  AND sensor_id IS NOT NULL
  AND timestamp IS NOT NULL;

-- ============================================================================
-- 5. Create Hourly Statistics Table (Output)
-- ============================================================================

CREATE TABLE hourly_stats_output (
    sensor_id STRING,
    dt STRING,
    hour STRING,
    record_count BIGINT,
    temp_min DOUBLE,
    temp_max DOUBLE,
    temp_avg DOUBLE,
    humidity_min DOUBLE,
    humidity_max DOUBLE,
    humidity_avg DOUBLE,
    light_min DOUBLE,
    light_max DOUBLE,
    light_avg DOUBLE,
    temp_stddev DOUBLE,
    humidity_stddev DOUBLE
) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://localhost:9000/output/hourly_stats/',
    'format' = 'csv',
    'csv.field-delimiter' = ','
);

-- ============================================================================
-- 6. Create Daily Statistics Table (Output)
-- ============================================================================

CREATE TABLE daily_stats_output (
    sensor_id STRING,
    dt STRING,
    record_count BIGINT,
    temp_min DOUBLE,
    temp_max DOUBLE,
    temp_avg DOUBLE,
    humidity_min DOUBLE,
    humidity_max DOUBLE,
    humidity_avg DOUBLE,
    light_min DOUBLE,
    light_max DOUBLE,
    light_avg DOUBLE,
    temp_stddev DOUBLE,
    humidity_stddev DOUBLE,
    light_stddev DOUBLE
) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://localhost:9000/output/daily_stats/',
    'format' = 'csv',
    'csv.field-delimiter' = ','
);

-- ============================================================================
-- 7. Calculate Hourly Statistics
-- ============================================================================

-- Insert hourly statistics
INSERT INTO hourly_stats_output
SELECT 
    sensor_id,
    dt,
    hour,
    COUNT(*) AS record_count,
    MIN(temperature) AS temp_min,
    MAX(temperature) AS temp_max,
    AVG(temperature) AS temp_avg,
    MIN(humidity) AS humidity_min,
    MAX(humidity) AS humidity_max,
    AVG(humidity) AS humidity_avg,
    MIN(light_intensity) AS light_min,
    MAX(light_intensity) AS light_max,
    AVG(light_intensity) AS light_avg,
    STDDEV(temperature) AS temp_stddev,
    STDDEV(humidity) AS humidity_stddev
FROM cleaned_historical_data
GROUP BY sensor_id, dt, hour;

-- ============================================================================
-- 8. Calculate Daily Statistics
-- ============================================================================

-- Insert daily statistics
INSERT INTO daily_stats_output
SELECT 
    sensor_id,
    dt,
    COUNT(*) AS record_count,
    MIN(temperature) AS temp_min,
    MAX(temperature) AS temp_max,
    AVG(temperature) AS temp_avg,
    MIN(humidity) AS humidity_min,
    MAX(humidity) AS humidity_max,
    AVG(humidity) AS humidity_avg,
    MIN(light_intensity) AS light_min,
    MAX(light_intensity) AS light_max,
    AVG(light_intensity) AS light_avg,
    STDDEV(temperature) AS temp_stddev,
    STDDEV(humidity) AS humidity_stddev,
    STDDEV(light_intensity) AS light_stddev
FROM cleaned_historical_data
GROUP BY sensor_id, dt;

-- ============================================================================
-- 9. Analysis Queries
-- ============================================================================

-- 9.1 Average Humidity per Sensor (Required Query)
SELECT 
    sensor_id,
    AVG(humidity) AS avg_humidity,
    COUNT(*) AS record_count
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id
ORDER BY sensor_id;

-- 9.2 Temperature Anomaly Detection
SELECT 
    sensor_id,
    dt,
    hour,
    AVG(temperature) AS avg_temp,
    'HIGH_TEMP' AS alert_type
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) > 35
ORDER BY avg_temp DESC;

SELECT 
    sensor_id,
    dt,
    hour,
    AVG(temperature) AS avg_temp,
    'LOW_TEMP' AS alert_type
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) < 5
ORDER BY avg_temp ASC;

-- 9.3 Humidity Analysis
SELECT 
    sensor_id,
    dt,
    AVG(humidity) AS avg_humidity,
    MIN(humidity) AS min_humidity,
    MAX(humidity) AS max_humidity,
    CASE 
        WHEN AVG(humidity) > 90 THEN 'VERY_HUMID'
        WHEN AVG(humidity) > 70 THEN 'HUMID'
        WHEN AVG(humidity) > 30 THEN 'COMFORTABLE'
        WHEN AVG(humidity) > 20 THEN 'DRY'
        ELSE 'VERY_DRY'
    END AS humidity_level
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt
ORDER BY avg_humidity DESC;

-- 9.4 Light Intensity Analysis
SELECT 
    sensor_id,
    dt,
    AVG(light_intensity) AS avg_light,
    MIN(light_intensity) AS min_light,
    MAX(light_intensity) AS max_light,
    CASE 
        WHEN AVG(light_intensity) > 10000 THEN 'VERY_BRIGHT'
        WHEN AVG(light_intensity) > 5000 THEN 'BRIGHT'
        WHEN AVG(light_intensity) > 2000 THEN 'MODERATE'
        WHEN AVG(light_intensity) > 500 THEN 'DIM'
        ELSE 'DARK'
    END AS light_level
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt
ORDER BY avg_light DESC;

-- 9.5 Hourly Distribution Analysis
SELECT 
    hour,
    COUNT(*) AS record_count,
    AVG(temperature) AS avg_temp,
    AVG(humidity) AS avg_humidity,
    AVG(light_intensity) AS avg_light
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY hour
ORDER BY hour;

-- 9.6 Sensor Comparison
SELECT 
    sensor_id,
    AVG(temperature) AS overall_avg_temp,
    AVG(humidity) AS overall_avg_humidity,
    AVG(light_intensity) AS overall_avg_light,
    COUNT(*) AS total_records,
    MIN(dt) AS start_date,
    MAX(dt) AS end_date
FROM cleaned_historical_data
GROUP BY sensor_id
ORDER BY overall_avg_temp DESC;

-- ============================================================================
-- 10. Advanced Analytics
-- ============================================================================

-- 10.1 Daily Trend Analysis
SELECT 
    sensor_id,
    dt,
    AVG(temperature) AS daily_avg_temp,
    AVG(humidity) AS daily_avg_humidity,
    LAG(AVG(temperature)) OVER (PARTITION BY sensor_id ORDER BY dt) AS prev_day_avg_temp,
    AVG(temperature) - LAG(AVG(temperature)) OVER (PARTITION BY sensor_id ORDER BY dt) AS temp_change
FROM cleaned_historical_data
WHERE dt BETWEEN '2026-05-01' AND '2026-05-31'
GROUP BY sensor_id, dt
ORDER BY sensor_id, dt;

-- 10.2 Correlation Analysis (Temperature vs Humidity)
SELECT 
    sensor_id,
    CORR(temperature, humidity) AS temp_humidity_corr,
    CORR(temperature, light_intensity) AS temp_light_corr,
    CORR(humidity, light_intensity) AS humidity_light_corr
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id;

-- 10.3 Percentile Analysis
SELECT 
    sensor_id,
    dt,
    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY temperature) AS temp_25th,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY temperature) AS temp_median,
    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY temperature) AS temp_75th,
    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY humidity) AS humidity_25th,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY humidity) AS humidity_median,
    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY humidity) AS humidity_75th
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt;

-- ============================================================================
-- 11. Export Results
-- ============================================================================

-- 11.1 Export Daily Summary to HDFS
INSERT OVERWRITE DIRECTORY '/data/output/daily_summary'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT 
    sensor_id,
    dt,
    COUNT(*) AS record_count,
    AVG(temperature) AS avg_temp,
    AVG(humidity) AS avg_humidity,
    AVG(light_intensity) AS avg_light,
    MIN(temperature) AS min_temp,
    MAX(temperature) AS max_temp
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt;

-- 11.2 Export Anomaly Reports
INSERT OVERWRITE DIRECTORY '/data/output/anomaly_reports'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT 
    sensor_id,
    dt,
    hour,
    'TEMPERATURE' AS anomaly_type,
    AVG(temperature) AS value,
    CASE 
        WHEN AVG(temperature) > 35 THEN 'HIGH'
        WHEN AVG(temperature) < 5 THEN 'LOW'
    END AS severity
FROM cleaned_historical_data
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) > 35 OR AVG(temperature) < 5;

-- ============================================================================
-- 12. Verification Queries
-- ============================================================================

-- Check data load
SELECT COUNT(*) AS total_records FROM cleaned_historical_data;

-- Show data distribution
SELECT 
    dt,
    COUNT(*) AS daily_records,
    COUNT(DISTINCT sensor_id) AS sensor_count
FROM cleaned_historical_data
GROUP BY dt
ORDER BY dt;

-- Show sample data
SELECT * FROM cleaned_historical_data LIMIT 10;

-- Show hourly statistics
SELECT * FROM hourly_stats_output LIMIT 10;

-- Show daily statistics
SELECT * FROM daily_stats_output LIMIT 10;

-- ============================================================================
-- How to Run:
-- ============================================================================
-- 1. Make sure historical data is available in HDFS:
--    hdfs dfs -put /path/to/clean/data /data/clean/
--
-- 2. Start Flink SQL Client in batch mode:
--    bin/sql-client.sh embedded
--
-- 3. Execute this script:
--    SET 'execution.runtime-mode' = 'batch';
--    SOURCE 'batch.sql';
--
-- 4. Check results in output directory:
--    hdfs dfs -cat /output/hourly_stats/* | head
--    hdfs dfs -cat /output/daily_stats/* | head
--
-- 5. Query results directly:
--    SELECT * FROM hourly_stats_output WHERE dt = '2026-05-09';
--    SELECT * FROM daily_stats_output WHERE dt = '2026-05-09';
