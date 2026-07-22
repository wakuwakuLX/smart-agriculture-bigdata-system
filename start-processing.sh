#!/bin/bash
# ============================================================
# Smart Agriculture - Start Data Processing Script
# Start all data generators and processors
# ============================================================

set -e

# ============================================================
# Configuration
# ============================================================

PROJECT_DIR="/opt/my-project/DSJ_QM"
LOG_DIR="/var/log/smart_agri"
PID_DIR="/var/run/smart_agri"

mkdir -p "$LOG_DIR"
mkdir -p "$PID_DIR"

# ============================================================
# Helper Functions
# ============================================================

log_info() {
    echo -e "\033[32m[INFO] $1\033[0m"
}

log_error() {
    echo -e "\033[31m[ERROR] $1\033[0m"
}

# ============================================================
# Start Lambda Architecture Components
# ============================================================

start_mqtt_producer() {
    log_info "Starting MQTT Producer..."
    cd "$PROJECT_DIR/lambda_smart_agri"
    nohup python3 producer.py > "$LOG_DIR/mqtt_producer.log" 2>&1 &
    echo $! > "$PID_DIR/mqtt_producer.pid"
    log_info "MQTT Producer started (PID: $(cat "$PID_DIR/mqtt_producer.pid"))"
}

start_mqtt_cleaner() {
    log_info "Starting MQTT Cleaner..."
    cd "$PROJECT_DIR/lambda_smart_agri"
    nohup python3 cleaner.py > "$LOG_DIR/mqtt_cleaner.log" 2>&1 &
    echo $! > "$PID_DIR/mqtt_cleaner.pid"
    log_info "MQTT Cleaner started (PID: $(cat "$PID_DIR/mqtt_cleaner.pid"))"
}

# ============================================================
# Start Flink Stream-Batch Architecture Components
# ============================================================

start_kafka_generator() {
    log_info "Starting Kafka Generator..."
    cd "$PROJECT_DIR/flink_stream_batch"
    nohup python3 generator.py > "$LOG_DIR/kafka_generator.log" 2>&1 &
    echo $! > "$PID_DIR/kafka_generator.pid"
    log_info "Kafka Generator started (PID: $(cat "$PID_DIR/kafka_generator.pid"))"
}

# ============================================================
# Start Web Dashboard
# ============================================================

start_dashboard() {
    log_info "Starting Lambda Dashboard on port 5000..."
    cd "$PROJECT_DIR/lambda_smart_agri"
    nohup python3 -m http.server 5000 --bind 0.0.0.0 > "$LOG_DIR/dashboard_lambda.log" 2>&1 &
    echo $! > "$PID_DIR/dashboard_lambda.pid"
    log_info "Lambda Dashboard started (PID: $(cat "$PID_DIR/dashboard_lambda.pid"))"

    log_info "Starting Flink Dashboard on port 5001..."
    cd "$PROJECT_DIR/flink_stream_batch"
    nohup python3 -m http.server 5001 --bind 0.0.0.0 > "$LOG_DIR/dashboard_flink.log" 2>&1 &
    echo $! > "$PID_DIR/dashboard_flink.pid"
    log_info "Flink Dashboard started (PID: $(cat "$PID_DIR/dashboard_flink.pid"))"
}

# ============================================================
# Start All Components
# ============================================================

start_all() {
    echo "============================================================"
    echo "Starting Smart Agriculture Data Processing Components"
    echo "============================================================"
    
    # Lambda Architecture
    start_mqtt_producer
    start_mqtt_cleaner
    
    # Flink Architecture
    start_kafka_generator
    
    # Web Dashboard
    start_dashboard
    
    echo ""
    echo "============================================================"
    echo "✅ All data processing components started!"
    echo "============================================================"
    echo ""
    echo "Running processes:"
    ps aux | grep -E "(producer|cleaner|generator)" | grep -v grep
    echo ""
    echo "Logs can be found in: $LOG_DIR"
    echo "PIDs are stored in: $PID_DIR"
    echo ""
    echo "To stop all components: ./start-processing.sh stop"
    echo "============================================================"
}

# ============================================================
# Stop All Components
# ============================================================

stop_all() {
    echo "============================================================"
    echo "Stopping Smart Agriculture Data Processing Components"
    echo "============================================================"
    
    pids=(
        "mqtt_producer.pid"
        "mqtt_cleaner.pid"
        "kafka_generator.pid"
        "dashboard_lambda.pid"
        "dashboard_flink.pid"
    )
    
    for pidfile in "${pids[@]}"; do
        if [ -f "$PID_DIR/$pidfile" ]; then
            pid=$(cat "$PID_DIR/$pidfile")
            log_info "Stopping $(basename "$pidfile" .pid) (PID: $pid)..."
            kill "$pid" 2>/dev/null || true
            rm "$PID_DIR/$pidfile"
        fi
    done
    
    # Kill any remaining processes
    pkill -f "producer.py" 2>/dev/null || true
    pkill -f "cleaner.py" 2>/dev/null || true
    pkill -f "generator.py" 2>/dev/null || true
    pkill -f "http.server" 2>/dev/null || true
    
    echo ""
    echo "============================================================"
    echo "✅ All data processing components stopped!"
    echo "============================================================"
}

# ============================================================
# Show Status
# ============================================================

status() {
    echo "============================================================"
    echo "Smart Agriculture Data Processing Status"
    echo "============================================================"
    echo ""
    
    processes=(
        "MQTT Producer:producer.py"
        "MQTT Cleaner:cleaner.py"
        "Kafka Generator:generator.py"
        "Lambda Dashboard:http.server.*5000"
        "Flink Dashboard:http.server.*5001"
    )
    
    echo "┌───────────────────┬─────────┬─────────────┐"
    echo "│    Component      │   PID   │    Status   │"
    echo "├───────────────────┼─────────┼─────────────┤"
    
    for process in "${processes[@]}"; do
        name=$(echo "$process" | cut -d: -f1)
        pattern=$(echo "$process" | cut -d: -f2)
        
        pid=$(pgrep -f "$pattern" 2>/dev/null | head -1)
        
        if [ -n "$pid" ]; then
            echo "│ $(printf '%-17s' "$name") │ $(printf '%7s' "$pid") │ ✓ Running      │"
        else
            echo "│ $(printf '%-17s' "$name") │ $(printf '%7s' "-") │ ✗ Stopped     │"
        fi
    done
    
    echo "└───────────────────┴─────────┴─────────────┘"
    echo ""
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
        sleep 2
        start_all
        ;;
    *)
        echo "Usage: $0 {start|stop|status|restart}"
        exit 1
        ;;
esac
