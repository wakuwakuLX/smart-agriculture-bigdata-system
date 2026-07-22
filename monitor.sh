#!/bin/bash
# ============================================================
# Smart Agriculture - Monitoring Script
# Real-time monitoring of services and data flow
# ============================================================

set -e

# ============================================================
# Configuration
# ============================================================

ECS_IP="your-ecs-public-ip"
LOG_DIR="/var/log/smart_agri"
DATA_DIR="/data/smart_agriculture"

# ============================================================
# Helper Functions
# ============================================================

log_info() {
    echo -e "\033[32m[$(date +'%Y-%m-%d %H:%M:%S')] INFO: $1\033[0m"
}

log_warn() {
    echo -e "\033[33m[$(date +'%Y-%m-%d %H:%M:%S')] WARN: $1\033[0m"
}

log_error() {
    echo -e "\033[31m[$(date +'%Y-%m-%d %H:%M:%S')] ERROR: $1\033[0m"
}

check_port() {
    local port=$1
    if nc -z localhost "$port" 2>/dev/null; then
        echo -e "\033[32m✓\033[0m"
    else
        echo -e "\033[31m✗\033[0m"
    fi
}

# ============================================================
# System Info
# ============================================================

show_system_info() {
    echo "============================================================"
    echo "System Information"
    echo "============================================================"
    echo "Hostname: $(hostname)"
    echo "IP Address: $ECS_IP"
    echo "Date/Time: $(date)"
    echo ""
    echo "CPU Usage: $(top -bn1 | grep 'Cpu(s)' | sed 's/.*, *\([0-9.]*\)%* id.*/\1/' | awk '{print 100 - $1}')%"
    echo "Memory Usage: $(free -m | grep Mem | awk '{print $3"/"$2"MB ("$3/$2*100"%)"}')"
    echo "Disk Usage: $(df -h / | grep / | awk '{print $5}')"
    echo "============================================================"
}

# ============================================================
# Service Status
# ============================================================

show_service_status() {
    echo ""
    echo "============================================================"
    echo "Service Status"
    echo "============================================================"
    echo ""
    
    echo "┌─────────────────┬─────────┬─────────────┐"
    echo "│    Service      │  Port   │    Status   │"
    echo "├─────────────────┼─────────┼─────────────┤"
    
    services=(
        "ZooKeeper:2181"
        "HDFS:9000"
        "HDFS UI:9870"
        "YARN:8088"
        "HBase:16000"
        "HBase UI:16010"
        "Kafka:9092"
        "Hive:10000"
        "Flink:8081"
        "MQTT:1883"
        "Flask:5000"
    )
    
    for service in "${services[@]}"; do
        name=$(echo "$service" | cut -d: -f1)
        port=$(echo "$service" | cut -d: -f2)
        status=$(check_port "$port")
        echo "│ $(printf '%-13s' "$name") │ $(printf '%-7s' "$port") │ $status            │"
    done
    
    echo "└─────────────────┴─────────┴─────────────┘"
    echo "============================================================"
}

# ============================================================
# Kafka Monitoring
# ============================================================

show_kafka_stats() {
    echo ""
    echo "============================================================"
    echo "Kafka Topic Statistics"
    echo "============================================================"
    
    KAFKA_HOME="/opt/kafka"
    
    if [ -f "$KAFKA_HOME/bin/kafka-topics.sh" ] && check_port 9092 | grep -q "✓"; then
        echo ""
        echo "Topics:"
        "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092 2>/dev/null || echo "  Unable to list topics"
        
        echo ""
        echo "Topic Details:"
        topics=$("$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092 2>/dev/null)
        for topic in $topics; do
            echo ""
            echo "Topic: $topic"
            "$KAFKA_HOME/bin/kafka-topics.sh" --describe --topic "$topic" --bootstrap-server localhost:9092 2>/dev/null
        done
        
        echo ""
        echo "Consumer Groups:"
        "$KAFKA_HOME/bin/kafka-consumer-groups.sh" --list --bootstrap-server localhost:9092 2>/dev/null || echo "  No consumer groups"
    else
        echo "⚠️  Kafka is not running or not installed"
    fi
    
    echo "============================================================"
}

# ============================================================
# HDFS Monitoring
# ============================================================

show_hdfs_stats() {
    echo ""
    echo "============================================================"
    echo "HDFS Statistics"
    echo "============================================================"
    
    HADOOP_HOME="/opt/hadoop"
    
    if [ -f "$HADOOP_HOME/bin/hdfs" ] && check_port 9000 | grep -q "✓"; then
        echo ""
        echo "HDFS Capacity:"
        "$HADOOP_HOME/bin/hdfs" dfs -df -h / 2>/dev/null || echo "  Unable to get HDFS info"
        
        echo ""
        echo "Smart Agriculture Directory:"
        "$HADOOP_HOME/bin/hdfs" dfs -ls "/data/smart_agriculture" 2>/dev/null || echo "  Directory not found"
        
        echo ""
        echo "Raw Data Size:"
        "$HADOOP_HOME/bin/hdfs" dfs -du -s -h "/data/smart_agriculture/raw" 2>/dev/null || echo "  Unable to get size"
        
        echo ""
        echo "Clean Data Size:"
        "$HADOOP_HOME/bin/hdfs" dfs -du -s -h "/data/smart_agriculture/clean" 2>/dev/null || echo "  Unable to get size"
    else
        echo "⚠️  HDFS is not running or not installed"
    fi
    
    echo "============================================================"
}

# ============================================================
# HBase Monitoring
# ============================================================

show_hbase_stats() {
    echo ""
    echo "============================================================"
    echo "HBase Statistics"
    echo "============================================================"
    
    HBASE_HOME="/opt/hbase"
    
    if [ -f "$HBASE_HOME/bin/hbase" ] && check_port 16000 | grep -q "✓"; then
        echo ""
        echo "HBase Tables:"
        "$HBASE_HOME/bin/hbase" shell -n "list" 2>/dev/null | grep -v "TABLE" | grep -v "\-\-\-\-" || echo "  No tables found"
        
        echo ""
        echo "Table Sizes:"
        tables=$("$HBASE_HOME/bin/hbase" shell -n "list" 2>/dev/null | grep -v "TABLE" | grep -v "\-\-\-\-" | tr -d ' ')
        for table in $tables; do
            if [ -n "$table" ]; then
                echo "  $table: $(echo "count '$table'" | "$HBASE_HOME/bin/hbase" shell -n 2>/dev/null | grep -E "^[0-9]+$" || echo "N/A") rows"
            fi
        done
    else
        echo "⚠️  HBase is not running or not installed"
    fi
    
    echo "============================================================"
}

# ============================================================
# Log Monitoring
# ============================================================

show_logs() {
    echo ""
    echo "============================================================"
    echo "Recent Log Entries"
    echo "============================================================"
    
    logs=(
        "hadoop.log"
        "hbase.log"
        "kafka.log"
        "hive.log"
        "flink.log"
        "mosquitto.log"
    )
    
    for logfile in "${logs[@]}"; do
        if [ -f "$LOG_DIR/$logfile" ]; then
            echo ""
            echo "$logfile (last 5 lines):"
            echo "──────────────────────────────────────"
            tail -5 "$LOG_DIR/$logfile" | head -5
        fi
    done
    
    echo "============================================================"
}

# ============================================================
# Real-time Monitoring
# ============================================================

monitor_realtime() {
    echo ""
    echo "============================================================"
    echo "Real-time Data Flow Monitoring"
    echo "============================================================"
    echo "Press Ctrl+C to exit"
    echo "============================================================"
    
    KAFKA_HOME="/opt/kafka"
    
    if [ -f "$KAFKA_HOME/bin/kafka-console-consumer.sh" ] && check_port 9092 | grep -q "✓"; then
        echo ""
        echo "📡 Live sensor data (sensor_data topic):"
        echo "──────────────────────────────────────"
        "$KAFKA_HOME/bin/kafka-console-consumer.sh" \
            --topic sensor_data \
            --bootstrap-server localhost:9092 \
            --property print.key=true \
            --property key.separator=" | " \
            --max-messages 10
    else
        echo "⚠️  Cannot monitor Kafka - service not running"
    fi
    
    echo "============================================================"
}

# ============================================================
# Main Menu
# ============================================================

usage() {
    echo "============================================================"
    echo "Smart Agriculture Monitoring Tool"
    echo "============================================================"
    echo "Usage: $0 <option>"
    echo ""
    echo "Options:"
    echo "  all          - Show all information"
    echo "  system       - Show system information"
    echo "  services     - Show service status"
    echo "  kafka        - Show Kafka statistics"
    echo "  hdfs         - Show HDFS statistics"
    echo "  hbase        - Show HBase statistics"
    echo "  logs         - Show recent log entries"
    echo "  monitor      - Real-time data flow monitoring"
    echo "  help         - Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 all"
    echo "  $0 services"
    echo "  $0 monitor"
    echo "============================================================"
}

# ============================================================
# Main Execution
# ============================================================

case "$1" in
    all)
        show_system_info
        show_service_status
        show_kafka_stats
        show_hdfs_stats
        show_hbase_stats
        ;;
    system)
        show_system_info
        ;;
    services)
        show_service_status
        ;;
    kafka)
        show_kafka_stats
        ;;
    hdfs)
        show_hdfs_stats
        ;;
    hbase)
        show_hbase_stats
        ;;
    logs)
        show_logs
        ;;
    monitor)
        monitor_realtime
        ;;
    help)
        usage
        ;;
    *)
        echo "Unknown option: $1"
        echo ""
        usage
        exit 1
        ;;
esac
