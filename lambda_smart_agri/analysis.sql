-- Smart Agriculture - Hive Analysis Queries
-- Offline analysis for historical sensor data

-- ============================================================================
-- 1. Load cleaned data into partitioned table
-- ============================================================================

-- Set dynamic partition mode
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

-- Load data and create partitions based on event_time
INSERT INTO TABLE sensor_data_cleaned
PARTITION (dt, hour)
SELECT 
    sensor_id,
    event_time,
    temperature,
    humidity,
    light_intensity,
    SUBSTR(event_time, 1, 10) AS dt,
    SUBSTR(event_time, 12, 2) AS hour
FROM sensor_data_raw
WHERE event_time IS NOT NULL;

-- ============================================================================
-- 2. Hourly Statistics Analysis
-- ============================================================================

-- Calculate hourly statistics for each sensor
INSERT OVERWRITE TABLE sensor_hourly_stats
PARTITION (dt, hour)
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
    AVG(light_intensity) AS light_avg
FROM sensor_data_cleaned
GROUP BY sensor_id, dt, hour;

-- Query hourly statistics
SELECT 
    sensor_id,
    dt,
    hour,
    record_count,
    temp_min,
    temp_max,
    temp_avg,
    humidity_avg,
    light_avg
FROM sensor_hourly_stats
WHERE dt = '2026-05-09'
ORDER BY sensor_id, hour;

-- ============================================================================
-- 3. Daily Statistics Analysis
-- ============================================================================

-- Calculate daily statistics for each sensor
INSERT OVERWRITE TABLE sensor_daily_stats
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
    AVG(light_intensity) AS light_avg
FROM sensor_data_cleaned
GROUP BY sensor_id, dt;

-- Query daily statistics
SELECT 
    sensor_id,
    dt,
    record_count,
    temp_min,
    temp_max,
    temp_avg,
    humidity_avg,
    light_avg
FROM sensor_daily_stats
WHERE dt = '2026-05-09'
ORDER BY sensor_id;

-- ============================================================================
-- 4. Average Humidity Query (Example from requirements)
-- ============================================================================

-- Calculate average humidity per sensor for a specific date
SELECT 
    sensor_id,
    AVG(humidity) AS avg_humidity,
    COUNT(*) AS record_count
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id
ORDER BY sensor_id;

-- ============================================================================
-- 5. Temperature Anomaly Detection
-- ============================================================================

-- Identify high temperature alerts (> 35°C)
SELECT 
    sensor_id,
    dt,
    hour,
    AVG(temperature) AS avg_temp,
    'HIGH_TEMP' AS alert_type
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) > 35
ORDER BY avg_temp DESC;

-- Identify low temperature alerts (< 5°C)
SELECT 
    sensor_id,
    dt,
    hour,
    AVG(temperature) AS avg_temp,
    'LOW_TEMP' AS alert_type
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) < 5
ORDER BY avg_temp ASC;

-- ============================================================================
-- 6. Humidity Anomaly Detection
-- ============================================================================

-- High humidity alerts (> 90%)
SELECT 
    sensor_id,
    dt,
    hour,
    AVG(humidity) AS avg_humidity,
    'HIGH_HUMIDITY' AS alert_type
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(humidity) > 90
ORDER BY avg_humidity DESC;

-- Low humidity alerts (< 20%)
SELECT 
    sensor_id,
    dt,
    hour,
    AVG(humidity) AS avg_humidity,
    'LOW_HUMIDITY' AS alert_type
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(humidity) < 20
ORDER BY avg_humidity ASC;

-- ============================================================================
-- 7. Light Intensity Analysis
-- ============================================================================

-- Average light intensity per sensor per day
SELECT 
    sensor_id,
    dt,
    AVG(light_intensity) AS avg_light,
    MIN(light_intensity) AS min_light,
    MAX(light_intensity) AS max_light
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt
ORDER BY sensor_id;

-- ============================================================================
-- 8. Export Results to HDFS
-- ============================================================================

-- Export daily statistics to HDFS directory
INSERT OVERWRITE DIRECTORY '/data/output/daily_stats'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
SELECT 
    sensor_id,
    dt,
    record_count,
    temp_min,
    temp_max,
    temp_avg,
    humidity_min,
    humidity_max,
    humidity_avg,
    light_min,
    light_max,
    light_avg
FROM sensor_daily_stats
WHERE dt = '2026-05-09';

-- ============================================================================
-- 9. Monthly Trend Analysis
-- ============================================================================

-- Calculate monthly averages
SELECT 
    sensor_id,
    SUBSTR(dt, 1, 7) AS month,
    AVG(temp_avg) AS monthly_avg_temp,
    AVG(humidity_avg) AS monthly_avg_humidity,
    AVG(light_avg) AS monthly_avg_light,
    SUM(record_count) AS total_records
FROM sensor_hourly_stats
GROUP BY sensor_id, SUBSTR(dt, 1, 7)
ORDER BY sensor_id, month;

-- ============================================================================
-- 10. Comparison Between Sensors
-- ============================================================================

-- Compare performance across all sensors
SELECT 
    sensor_id,
    AVG(temp_avg) AS overall_avg_temp,
    AVG(humidity_avg) AS overall_avg_humidity,
    AVG(light_avg) AS overall_avg_light,
    COUNT(*) AS total_hours
FROM sensor_hourly_stats
WHERE dt = '2026-05-09'
GROUP BY sensor_id
ORDER BY overall_avg_temp DESC;
