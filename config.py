# -*- coding: utf-8 -*-
"""
大数据项目配置文件 - 智慧农业传感器数据处理系统
适配本地测试和阿里云ECS部署

使用方法：
- 本地测试：SERVER_HOST = "localhost"
- ECS部署：SERVER_HOST = "你的ECS内网IP" 或 "localhost"
"""

# ============================================
# 服务器配置 - 修改为你的阿里云ECS公网IP
# ============================================
SERVER_HOST = "localhost"   # ECS上使用 "localhost" 或内网IP


# ============================================
# MQTT 配置
# ============================================
MQTT_CONFIG = {
    "broker": SERVER_HOST,
    "port": 1883,
    "topic": "sensor/data",
    "keepalive": 60
}


# ============================================
# Kafka 配置
# ============================================
KAFKA_CONFIG = {
    "bootstrap_servers": f"{SERVER_HOST}:9092",
    "topic": "sensor-data",
    "group_id": "sensor-group"
}


# ============================================
# HDFS 配置
# ============================================
HDFS_CONFIG = {
    "host": SERVER_HOST,
    "port": 50070,
    "user": "root",
    "base_path": "/user/sensor_data"
}


# ============================================
# Hive 配置
# ============================================
HIVE_CONFIG = {
    "host": SERVER_HOST,
    "port": 10000,
    "user": "root",
    "database": "sensor_db"
}


# ============================================
# HBase 配置
# ============================================
HBASE_CONFIG = {
    "host": SERVER_HOST,
    "port": 9090,
    "table": "sensor_stats"
}


# ============================================
# Flink 配置
# ============================================
FLINK_CONFIG = {
    "host": SERVER_HOST,
    "port": 8081,
    "job_manager_port": 6123
}


# ============================================
# Web 服务配置
# ============================================
WEB_CONFIG = {
    "host": "0.0.0.0",
    "port": 5000,
    "debug": False
}


# ============================================
# 数据文件路径配置
# ============================================
DATA_PATHS = {
    # Lambda架构
    "lambda_raw": "lambda_smart_agri/data/raw",
    "lambda_clean": "lambda_smart_agri/data/clean",
    "lambda_output": "lambda_smart_agri/output",

    # Flink架构
    "flink_output": "flink_stream_batch/output",
    "flink_alerts": "flink_stream_batch/output/alerts",

    # HDFS路径
    "hdfs_raw": "/data/smart_agriculture/raw",
    "hdfs_clean": "/data/smart_agriculture/clean",
    "hdfs_output": "/data/smart_agriculture/output"
}


# ============================================
# 数据验证规则
# ============================================
VALIDATION_RULES = {
    "temperature": {"min": -20, "max": 50, "unit": "°C"},
    "humidity": {"min": 0, "max": 100, "unit": "%"},
    "light_intensity": {"min": 0, "max": 15000, "unit": "Lux"}
}


# ============================================
# 告警阈值配置
# ============================================
ALERT_THRESHOLDS = {
    "temperature": {
        "high": 35,
        "low": 5
    },
    "humidity": {
        "high": 90,
        "low": 20
    },
    "light_intensity": {
        "high": 10000
    }
}


# ============================================
# 窗口配置
# ============================================
WINDOW_CONFIG = {
    "streaming_alert": "5 MINUTE",
    "streaming_stats": "1 MINUTE",
    "batch_hourly": "HOUR",
    "batch_daily": "DAY"
}


# ============================================
# 日志配置
# ============================================
LOG_CONFIG = {
    "level": "INFO",
    "format": "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    "dir": "logs"
}


# ============================================
# 传感器配置
# ============================================
SENSOR_CONFIG = {
    "count": 5,
    "ids": ["sensor_001", "sensor_002", "sensor_003", "sensor_004", "sensor_005"],
    "interval": 5  # 秒
}


if __name__ == "__main__":
    print("=" * 60)
    print("智慧农业大数据处理系统 - 配置文件")
    print("=" * 60)
    print(f"服务器地址: {SERVER_HOST}")
    print("-" * 60)
    print(f"MQTT: {MQTT_CONFIG['broker']}:{MQTT_CONFIG['port']}")
    print(f"Kafka: {KAFKA_CONFIG['bootstrap_servers']}")
    print(f"Hive: {HIVE_CONFIG['host']}:{HIVE_CONFIG['port']}")
    print(f"HBase: {HBASE_CONFIG['host']}:{HBASE_CONFIG['port']}")
    print(f"Flink: {FLINK_CONFIG['host']}:{FLINK_CONFIG['port']}")
    print(f"Web服务: {WEB_CONFIG['host']}:{WEB_CONFIG['port']}")
    print("=" * 60)
