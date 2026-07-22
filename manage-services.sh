#!/bin/bash
# ============================================================
# Smart Agriculture - Service Management Script
# One-click start/stop/status for all services
# ============================================================

set -e

# ============================================================
# Configuration
# ============================================================

# ECS IP Configuration
ECS_IP="your-ecs-public-ip"  # Replace with your ECS IP

# Service Paths
HADOOP_HOME="/opt/hadoop"
HBASE_HOME="/opt/hbase"
KAFKA_HOME="/opt/kafka"
FLINK_HOME="/opt/flink"
HIVE_HOME="/opt/hive"
ZOOKEEPER_HOME="/opt/zookeeper"

# Log Directories
LOG_DIR="/var/log/smart_agri"
mkdir -p "$LOG_DIR"

# ============================================================
# Helper Functions
# ============================================================

log_info() {
    echo -e "\033[32m[INFO] $1\033[0m"
}

log_warn() {
    echo -e "\033[33m[WARN] $1\033[0m"
}

log_error() {
    echo -e "\033[31m[ERROR] $1\033[0m"
}

check_process() {
    local process_name=$1
    if pgrep -f "$process_name" > /dev/null; then
        echo "RUNNING"
    else
        echo "STOPPED"
    fi
}

check_port() {
    local port=$1
    if nc -z localhost "$port" 2>/dev/null; then
        echo "OPEN"
    else
        echo "CLOSED"
    fi
}

# ============================================================
# Start Services
# ============================================================

start_zookeeper() {
    log_info "Starting ZooKeeper..."
    if [ -f "$ZOOKEEPER_HOME/bin/zkServer.sh" ]; then
        nohup "$ZOOKEEPER_HOME/bin/zkServer.sh" start > "$LOG_DIR/zookeeper.log" 2>&1 &
        sleep 10
        log_info "ZooKeeper started"
    else
        log_warn "ZooKeeper not found at $ZOOKEEPER_HOME"
    fi
}

start_hadoop() {
    log_info "Starting Hadoop..."
    if [ -f "$HADOOP_HOME/sbin/start-all.sh" ]; then
        "$HADOOP_HOME/sbin/start-all.sh" > "$LOG_DIR/hadoop.log" 2>&1
        sleep 30
        log_info "Hadoop started"
    else
        log_warn "Hadoop not found at $HADOOP_HOME"
    fi
}

start_hbase() {
    log_info "Starting HBase..."
    if [ -f "$HBASE_HOME/bin/start-hbase.sh" ]; then
        "$HBASE_HOME/bin/start-hbase.sh" > "$LOG_DIR/hbase.log" 2>&1
        sleep 20
        log_info "HBase started"
    else
        log_warn "HBase not found at $HBASE_HOME"
    fi
}

start_kafka() {
    log_info "Starting Kafka..."
    if [ -f "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
        nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_HOME/config/server.properties" > "$LOG_DIR/kafka.log" 2>&1 &
        sleep 15
        log_info "Kafka started"
    else
        log_warn "Kafka not found at $KAFKA_HOME"
    fi
}

start_hive() {
    log_info "Starting Hive Server..."
    if [ -f "$HIVE_HOME/bin/hiveserver2" ]; then
        nohup "$HIVE_HOME/bin/hiveserver2" > "$LOG_DIR/hive.log" 2>&1 &
        sleep 20
        log_info "Hive Server started"
    else
        log_warn "Hive not found at $HIVE_HOME"
    fi
}

start_flink() {
    log_info "Starting Flink..."
    if [ -f "$FLINK_HOME/bin/start-cluster.sh" ]; then
        "$FLINK_HOME/bin/start-cluster.sh" > "$LOG_DIR/flink.log" 2>&1
        sleep 10
        log_info "Flink started"
    else
        log_warn "Flink not found at $FLINK_HOME"
    fi
}

start_mosquitto() {
    log_info "Starting Mosquitto MQTT Broker..."
    if command -v mosquitto > /dev/null; then
        nohup mosquitto -c /etc/mosquitto/mosquitto.conf > "$LOG_DIR/mosquitto.log" 2>&1 &
        sleep 5
        log_info "Mosquitto started"
    else
        log_warn "Mosquitto not installed"
    fi
}

start_all() {
    echo "============================================================"
    echo "Starting All Smart Agriculture Services"
    echo "============================================================"
    
    start_zookeeper
    start_hadoop
    start_hbase
    start_kafka
    start_hive
    start_flink
    start_mosquitto
    
    echo ""
    echo "============================================================"
    echo "✅ All services started successfully!"
    echo "============================================================"
    echo ""
    echo "Service URLs:"
    echo "  - HDFS Web UI: http://$ECS_IP:9870"
    echo "  - YARN UI: http://$ECS_IP:8088"
    echo "  - HBase UI: http://$ECS_IP:16010"
    echo "  - Flink UI: http://$ECS_IP:8081"
    echo "  - Hive Server: $ECS_IP:10000"
    echo "  - Kafka: $ECS_IP:9092"
    echo "  - MQTT: $ECS_IP:1883"
    echo ""
    echo "Run './manage-services.sh status' to check status"
    echo "============================================================"
}

# ============================================================
# Stop Services
# ============================================================

stop_zookeeper() {
    log_info "Stopping ZooKeeper..."
    if [ -f "$ZOOKEEPER_HOME/bin/zkServer.sh" ]; then
        "$ZOOKEEPER_HOME/bin/zkServer.sh" stop > /dev/null 2>&1
        log_info "ZooKeeper stopped"
    fi
}

stop_hadoop() {
    log_info "Stopping Hadoop..."
    if [ -f "$HADOOP_HOME/sbin/stop-all.sh" ]; then
        "$HADOOP_HOME/sbin/stop-all.sh" > /dev/null 2>&1
        log_info "Hadoop stopped"
    fi
}

stop_hbase() {
    log_info "Stopping HBase..."
    if [ -f "$HBASE_HOME/bin/stop-hbase.sh" ]; then
        "$HBASE_HOME/bin/stop-hbase.sh" > /dev/null 2>&1
        log_info "HBase stopped"
    fi
}

stop_kafka() {
    log_info "Stopping Kafka..."
    if [ -f "$KAFKA_HOME/bin/kafka-server-stop.sh" ]; then
        "$KAFKA_HOME/bin/kafka-server-stop.sh" > /dev/null 2>&1
        sleep 5
        log_info "Kafka stopped"
    fi
}

stop_hive() {
    log_info "Stopping Hive Server..."
    pkill -f hiveserver2 > /dev/null 2>&1
    log_info "Hive Server stopped"
}

stop_flink() {
    log_info "Stopping Flink..."
    if [ -f "$FLINK_HOME/bin/stop-cluster.sh" ]; then
        "$FLINK_HOME/bin/stop-cluster.sh" > /dev/null 2>&1
        log_info "Flink stopped"
    fi
}

stop_mosquitto() {
    log_info "Stopping Mosquitto..."
    pkill -f mosquitto > /dev/null 2>&1
    log_info "Mosquitto stopped"
}

stop_all() {
    echo "============================================================"
    echo "Stopping All Smart Agriculture Services"
    echo "============================================================"
    
    stop_flink
    stop_hive
    stop_kafka
    stop_hbase
    stop_hadoop
    stop_zookeeper
    stop_mosquitto
    
    echo ""
    echo "============================================================"
    echo "✅ All services stopped successfully!"
    echo "============================================================"
}

# ============================================================
# Check Status
# ============================================================

status() {
    echo "============================================================"
    echo "Smart Agriculture Services Status"
    echo "============================================================"
    echo ""
    
    echo "┌─────────────────┬─────────────┬────────────┐"
    echo "│    Service      │   Status    │    Port    │"
    echo "├─────────────────┼─────────────┼────────────┤"
    
    # ZooKeeper
    zk_status=$(check_process "zkServer")
    zk_port=$(check_port 2181)
    echo "│ ZooKeeper       │ $(printf '%-11s' "$zk_status") │ $(printf '%-10s' "$zk_port") │"
    
    # HDFS
    hdfs_status=$(check_process "NameNode")
    hdfs_port=$(check_port 9000)
    echo "│ HDFS NameNode   │ $(printf '%-11s' "$hdfs_status") │ $(printf '%-10s' "$hdfs_port") │"
    
    # YARN
    yarn_status=$(check_process "ResourceManager")
    yarn_port=$(check_port 8088)
    echo "│ YARN            │ $(printf '%-11s' "$yarn_status") │ $(printf '%-10s' "$yarn_port") │"
    
    # HBase
    hbase_status=$(check_process "HMaster")
    hbase_port=$(check_port 16000)
    echo "│ HBase           │ $(printf '%-11s' "$hbase_status") │ $(printf '%-10s' "$hbase_port") │"
    
    # Kafka
    kafka_status=$(check_process "kafka.Kafka")
    kafka_port=$(check_port 9092)
    echo "│ Kafka           │ $(printf '%-11s' "$kafka_status") │ $(printf '%-10s' "$kafka_port") │"
    
    # Hive
    hive_status=$(check_process "hiveserver2")
    hive_port=$(check_port 10000)
    echo "│ Hive Server     │ $(printf '%-11s' "$hive_status") │ $(printf '%-10s' "$hive_port") │"
    
    # Flink
    flink_status=$(check_process "JobManager")
    flink_port=$(check_port 8081)
    echo "│ Flink           │ $(printf '%-11s' "$flink_status") │ $(printf '%-10s' "$flink_port") │"
    
    # Mosquitto
    mqtt_status=$(check_process "mosquitto")
    mqtt_port=$(check_port 1883)
    echo "│ Mosquitto MQTT  │ $(printf '%-11s' "$mqtt_status") │ $(printf '%-10s' "$mqtt_port") │"
    
    echo "└─────────────────┴─────────────┴────────────┘"
    echo ""
    
    # Check HBase tables
    echo "HBase Tables:"
    if [ -f "$HBASE_HOME/bin/hbase" ]; then
        "$HBASE_HOME/bin/hbase" shell -n "list" 2>/dev/null | grep -E "^sensor_" || echo "  No tables found or HBase not running"
    else
        echo "  HBase not installed"
    fi
    
    # Check Kafka topics
    echo ""
    echo "Kafka Topics:"
    if [ -f "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
        "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092 2>/dev/null || echo "  No topics found or Kafka not running"
    else
        echo "  Kafka not installed"
    fi
    
    echo ""
    echo "============================================================"
}

# ============================================================
# Create Kafka Topics
# ============================================================

create_topics() {
    echo "============================================================"
    echo "Creating Kafka Topics"
    echo "============================================================"
    
    if [ -f "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
        topics=("sensor_data" "temperature_alerts" "humidity_alerts" "sensor_stats")
        
        for topic in "${topics[@]}"; do
            if ! "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092 | grep -q "^$topic$"; then
                log_info "Creating topic: $topic"
                "$KAFKA_HOME/bin/kafka-topics.sh" --create \
                    --topic "$topic" \
                    --bootstrap-server localhost:9092 \
                    --partitions 1 \
                    --replication-factor 1
            else
                log_info "Topic $topic already exists"
            fi
        done
        
        echo ""
        echo "✅ Topics created successfully!"
        echo ""
        echo "Current topics:"
        "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092
    else
        log_error "Kafka not found at $KAFKA_HOME"
    fi
    
    echo "============================================================"
}

# ============================================================
# Create HBase Tables
# ============================================================

create_hbase_tables() {
    echo "============================================================"
    echo "Creating HBase Tables"
    echo "============================================================"
    
    if [ -f "$HBASE_HOME/bin/hbase" ]; then
        "$HBASE_HOME/bin/hbase" shell << EOF
create 'sensor_realtime', 'cf'
create 'sensor_stats', 'cf'
create 'sensor_alerts', 'cf'
list
EOF
        echo ""
        echo "✅ HBase tables created successfully!"
    else
        log_error "HBase not found at $HBASE_HOME"
    fi
    
    echo "============================================================"
}

# ============================================================
# Initialize HDFS Directories
# ============================================================

init_hdfs() {
    echo "============================================================"
    echo "Initializing HDFS Directories"
    echo "============================================================"
    
    if [ -f "$HADOOP_HOME/bin/hdfs" ]; then
        # Create HDFS directories
        directories=(
            "/data/smart_agriculture"
            "/data/smart_agriculture/raw"
            "/data/smart_agriculture/clean"
            "/data/smart_agriculture/output"
            "/user/hive"
            "/user/hive/warehouse"
            "/hbase"
        )
        
        for dir in "${directories[@]}"; do
            if ! "$HADOOP_HOME/bin/hdfs" dfs -test -d "$dir"; then
                log_info "Creating HDFS directory: $dir"
                "$HADOOP_HOME/bin/hdfs" dfs -mkdir -p "$dir"
                "$HADOOP_HOME/bin/hdfs" dfs -chmod 777 "$dir"
            else
                log_info "HDFS directory $dir already exists"
            fi
        done
        
        echo ""
        echo "✅ HDFS directories initialized successfully!"
        echo ""
        echo "HDFS Directory Structure:"
        "$HADOOP_HOME/bin/hdfs" dfs -ls "/data/smart_agriculture"
    else
        log_error "Hadoop not found at $HADOOP_HOME"
    fi
    
    echo "============================================================"
}

# ============================================================
# Main Menu
# ============================================================

usage() {
    echo "============================================================"
    echo "Smart Agriculture Service Management"
    echo "============================================================"
    echo "Usage: $0 <command>"
    echo ""
    echo "Commands:"
    echo "  start        - Start all services"
    echo "  stop         - Stop all services"
    echo "  status       - Check status of all services"
    echo "  restart      - Restart all services"
    echo "  init-hdfs    - Initialize HDFS directories"
    echo "  create-topics - Create Kafka topics"
    echo "  create-tables - Create HBase tables"
    echo "  init-all     - Initialize everything (HDFS + topics + tables)"
    echo "  help         - Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 start"
    echo "  $0 status"
    echo "  $0 init-all"
    echo "============================================================"
}

# ============================================================
# Main Execution
# ============================================================

case "$1" in
    start)
        start_all
        ;;
    stop)
        stop_all
        ;;
    status)
        status
        ;;
    restart)
        stop_all
        sleep 5
        start_all
        ;;
    init-hdfs)
        init_hdfs
        ;;
    create-topics)
        create_topics
        ;;
    create-tables)
        create_hbase_tables
        ;;
    init-all)
        init_hdfs
        create_topics
        create_hbase_tables
        ;;
    help)
        usage
        ;;
    *)
        echo "Unknown command: $1"
        echo ""
        usage
        exit 1
        ;;
esac
