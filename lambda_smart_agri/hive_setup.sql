-- Smart Agriculture - Hive Setup
-- Create external tables for sensor data

-- Drop tables if they exist
DROP TABLE IF EXISTS sensor_data_raw;
DROP TABLE IF EXISTS sensor_data_cleaned;
DROP TABLE IF EXISTS sensor_hourly_stats;
DROP TABLE IF EXISTS sensor_daily_stats;

-- Create raw data table (for importing from HDFS)
CREATE EXTERNAL TABLE sensor_data_raw (
    sensor_id STRING,
    event_time STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/raw'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Create cleaned data table with partitioning
-- Partitioned by date (dt) and hour for efficient querying
CREATE EXTERNAL TABLE sensor_data_cleaned (
    sensor_id STRING,
    event_time STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE
)
PARTITIONED BY (dt STRING, hour STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/clean';

-- Create hourly statistics table
CREATE TABLE sensor_hourly_stats (
    sensor_id STRING,
    dt STRING,
    hour STRING,
    record_count INT,
    temp_min DOUBLE,
    temp_max DOUBLE,
    temp_avg DOUBLE,
    humidity_min DOUBLE,
    humidity_max DOUBLE,
    humidity_avg DOUBLE,
    light_min DOUBLE,
    light_max DOUBLE,
    light_avg DOUBLE
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

-- Create daily statistics table
CREATE TABLE sensor_daily_stats (
    sensor_id STRING,
    dt STRING,
    record_count INT,
    temp_min DOUBLE,
    temp_max DOUBLE,
    temp_avg DOUBLE,
    humidity_min DOUBLE,
    humidity_max DOUBLE,
    humidity_avg DOUBLE,
    light_min DOUBLE,
    light_max DOUBLE,
    light_avg DOUBLE
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

-- Create temperature alert table
CREATE TABLE temperature_alerts (
    sensor_id STRING,
    dt STRING,
    hour STRING,
    avg_temp DOUBLE,
    alert_type STRING,
    alert_time STRING
)
STORED AS ORC;

-- Example: Add partition manually (if auto-partition doesn't work)
-- ALTER TABLE sensor_data_cleaned ADD PARTITION (dt='2026-05-09', hour='00');

-- Show table information
DESCRIBE FORMATTED sensor_data_cleaned;
SHOW TABLES;

-- Check data
SELECT COUNT(*) FROM sensor_data_raw;
SELECT COUNT(*) FROM sensor_data_cleaned;
