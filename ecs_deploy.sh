#!/bin/bash
# ============================================================
# Smart Agriculture - ECS Deployment Script
# One-click installation for Alibaba Cloud ECS
# ============================================================

set -e

# ============================================================
# Configuration
# ============================================================

# ECS Configuration
ECS_IP="your-ecs-public-ip"  # Replace with your ECS IP
ECS_USER="root"
ECS_PASS="your-password"

# Directories
INSTALL_DIR="/opt"
DATA_DIR="/data"
LOG_DIR="/var/log/smart_agri"

# Java Version
JAVA_VERSION="8"
JAVA_HOME="/usr/lib/jvm/java-${JAVA_VERSION}-openjdk-amd64"

# Hadoop Configuration
HADOOP_VERSION="3.3.6"
HADOOP_HOME="${INSTALL_DIR}/hadoop-${HADOOP_VERSION}"

# Hive Configuration
HIVE_VERSION="3.1.3"
HIVE_HOME="${INSTALL_DIR}/apache-hive-${HIVE_VERSION}-bin"

# HBase Configuration
HBASE_VERSION="2.5.5"
HBASE_HOME="${INSTALL_DIR}/hbase-${HBASE_VERSION}"

# Kafka Configuration
KAFKA_VERSION="3.6.1"
KAFKA_HOME="${INSTALL_DIR}/kafka_2.13-${KAFKA_VERSION}"

# Flink Configuration
FLINK_VERSION="1.18.1"
FLINK_HOME="${INSTALL_DIR}/flink-${FLINK_VERSION}"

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
    exit 1
}

check_root() {
    if [ "$(id -u)" != "0" ]; then
        log_error "This script must be run as root"
    fi
}

install_dependencies() {
    log_info "Installing system dependencies..."
    apt-get update && apt-get install -y \
        openjdk-${JAVA_VERSION}-jdk \
        wget \
        curl \
        git \
        ssh \
        net-tools \
        mosquitto \
        mosquitto-clients \
        python3 \
        python3-pip \
        python3-dev \
        libssl-dev \
        libsasl2-dev \
        liblz4-tool \
        zlib1g-dev \
        libsnappy-dev \
        && log_info "Dependencies installed successfully"
}

# ============================================================
# Java Installation
# ============================================================

install_java() {
    log_info "Checking Java installation..."
    if [ -d "$JAVA_HOME" ]; then
        log_info "Java ${JAVA_VERSION} already installed"
    else
        log_info "Installing Java ${JAVA_VERSION}..."
        apt-get install -y openjdk-${JAVA_VERSION}-jdk
    fi
    
    # Set environment variables
    echo "export JAVA_HOME=${JAVA_HOME}" >> /etc/profile
    echo "export PATH=\$JAVA_HOME/bin:\$PATH" >> /etc/profile
    source /etc/profile
    
    java -version && log_info "Java installation verified"
}

# ============================================================
# Hadoop Installation
# ============================================================

install_hadoop() {
    log_info "Installing Hadoop ${HADOOP_VERSION}..."
    
    # Download Hadoop
    if [ ! -d "$HADOOP_HOME" ]; then
        wget -q "https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" -P /tmp/
        tar -xzf "/tmp/hadoop-${HADOOP_VERSION}.tar.gz" -C "$INSTALL_DIR"
        rm "/tmp/hadoop-${HADOOP_VERSION}.tar.gz"
    fi
    
    # Create HDFS directories
    mkdir -p "${DATA_DIR}/hadoop/hdfs/namenode"
    mkdir -p "${DATA_DIR}/hadoop/hdfs/datanode"
    
    # Configure core-site.xml
    cat > "${HADOOP_HOME}/etc/hadoop/core-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://${ECS_IP}:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>${DATA_DIR}/hadoop/tmp</value>
    </property>
</configuration>
EOF
    
    # Configure hdfs-site.xml
    cat > "${HADOOP_HOME}/etc/hadoop/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>1</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file://${DATA_DIR}/hadoop/hdfs/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file://${DATA_DIR}/hadoop/hdfs/datanode</value>
    </property>
    <property>
        <name>dfs.permissions.enabled</name>
        <value>false</value>
    </property>
</configuration>
EOF
    
    # Configure mapred-site.xml
    cp "${HADOOP_HOME}/etc/hadoop/mapred-site.xml.template" "${HADOOP_HOME}/etc/hadoop/mapred-site.xml"
    cat > "${HADOOP_HOME}/etc/hadoop/mapred-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
</configuration>
EOF
    
    # Configure yarn-site.xml
    cat > "${HADOOP_HOME}/etc/hadoop/yarn-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
    <property>
        <name>yarn.resourcemanager.address</name>
        <value>${ECS_IP}:8032</value>
    </property>
    <property>
        <name>yarn.resourcemanager.scheduler.address</name>
        <value>${ECS_IP}:8030</value>
    </property>
    <property>
        <name>yarn.resourcemanager.webapp.address</name>
        <value>${ECS_IP}:8088</value>
    </property>
</configuration>
EOF
    
    # Set environment variables
    echo "export HADOOP_HOME=${HADOOP_HOME}" >> /etc/profile
    echo "export PATH=\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$PATH" >> /etc/profile
    source /etc/profile
    
    # Format HDFS
    log_info "Formatting HDFS..."
    "${HADOOP_HOME}/bin/hdfs" namenode -format -force
    
    log_info "Hadoop ${HADOOP_VERSION} installed successfully"
}

# ============================================================
# Hive Installation
# ============================================================

install_hive() {
    log_info "Installing Hive ${HIVE_VERSION}..."
    
    # Download Hive
    if [ ! -d "$HIVE_HOME" ]; then
        wget -q "https://dlcdn.apache.org/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz" -P /tmp/
        tar -xzf "/tmp/apache-hive-${HIVE_VERSION}-bin.tar.gz" -C "$INSTALL_DIR"
        rm "/tmp/apache-hive-${HIVE_VERSION}-bin.tar.gz"
    fi
    
    # Configure hive-site.xml
    cat > "${HIVE_HOME}/conf/hive-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>javax.jdo.option.ConnectionURL</name>
        <value>jdbc:derby:;databaseName=${DATA_DIR}/hive/metastore_db;create=true</value>
    </property>
    <property>
        <name>datanucleus.autoCreateSchema</name>
        <value>true</value>
    </property>
    <property>
        <name>hive.metastore.warehouse.dir</name>
        <value>/user/hive/warehouse</value>
    </property>
    <property>
        <name>hive.server2.thrift.port</name>
        <value>10000</value>
    </property>
    <property>
        <name>hive.server2.thrift.bind.host</name>
        <value>${ECS_IP}</value>
    </property>
    <property>
        <name>hive.server2.enable.doAs</name>
        <value>false</value>
    </property>
</configuration>
EOF
    
    # Set environment variables
    echo "export HIVE_HOME=${HIVE_HOME}" >> /etc/profile
    echo "export PATH=\$HIVE_HOME/bin:\$PATH" >> /etc/profile
    source /etc/profile
    
    # Initialize metastore
    log_info "Initializing Hive metastore..."
    "${HIVE_HOME}/bin/schematool" -initSchema -dbType derby
    
    log_info "Hive ${HIVE_VERSION} installed successfully"
}

# ============================================================
# HBase Installation
# ============================================================

install_hbase() {
    log_info "Installing HBase ${HBASE_VERSION}..."
    
    # Download HBase
    if [ ! -d "$HBASE_HOME" ]; then
        wget -q "https://dlcdn.apache.org/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz" -P /tmp/
        tar -xzf "/tmp/hbase-${HBASE_VERSION}-bin.tar.gz" -C "$INSTALL_DIR"
        rm "/tmp/hbase-${HBASE_VERSION}-bin.tar.gz"
    fi
    
    # Configure hbase-site.xml
    cat > "${HBASE_HOME}/conf/hbase-site.xml" <<EOF
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>hbase.rootdir</name>
        <value>hdfs://${ECS_IP}:9000/hbase</value>
    </property>
    <property>
        <name>hbase.zookeeper.property.dataDir</name>
        <value>${DATA_DIR}/hbase/zookeeper</value>
    </property>
    <property>
        <name>hbase.cluster.distributed</name>
        <value>true</value>
    </property>
    <property>
        <name>hbase.master</name>
        <value>${ECS_IP}:16000</value>
    </property>
    <property>
        <name>hbase.master.port</name>
        <value>16000</value>
    </property>
    <property>
        <name>hbase.master.info.port</name>
        <value>16010</value>
    </property>
    <property>
        <name>hbase.regionserver.port</name>
        <value>16020</value>
    </property>
    <property>
        <name>hbase.regionserver.info.port</name>
        <value>16030</value>
    </property>
</configuration>
EOF
    
    # Configure regionservers
    echo "${ECS_IP}" > "${HBASE_HOME}/conf/regionservers"
    
    # Set environment variables
    echo "export HBASE_HOME=${HBASE_HOME}" >> /etc/profile
    echo "export PATH=\$HBASE_HOME/bin:\$PATH" >> /etc/profile
    source /etc/profile
    
    log_info "HBase ${HBASE_VERSION} installed successfully"
}

# ============================================================
# Kafka Installation
# ============================================================

install_kafka() {
    log_info "Installing Kafka ${KAFKA_VERSION}..."
    
    # Download Kafka
    if [ ! -d "$KAFKA_HOME" ]; then
        wget -q "https://dlcdn.apache.org/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz" -P /tmp/
        tar -xzf "/tmp/kafka_2.13-${KAFKA_VERSION}.tgz" -C "$INSTALL_DIR"
        rm "/tmp/kafka_2.13-${KAFKA_VERSION}.tgz"
    fi
    
    # Configure server.properties
    cat > "${KAFKA_HOME}/config/server.properties" <<EOF
broker.id=0
listeners=PLAINTEXT://${ECS_IP}:9092
advertised.listeners=PLAINTEXT://${ECS_IP}:9092
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=${DATA_DIR}/kafka/logs
num.partitions=1
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
zookeeper.connect=${ECS_IP}:2181
zookeeper.connection.timeout.ms=18000
group.initial.rebalance.delay.ms=0
EOF
    
    # Set environment variables
    echo "export KAFKA_HOME=${KAFKA_HOME}" >> /etc/profile
    echo "export PATH=\$KAFKA_HOME/bin:\$PATH" >> /etc/profile
    source /etc/profile
    
    log_info "Kafka ${KAFKA_VERSION} installed successfully"
}

# ============================================================
# Flink Installation
# ============================================================

install_flink() {
    log_info "Installing Flink ${FLINK_VERSION}..."
    
    # Download Flink
    if [ ! -d "$FLINK_HOME" ]; then
        wget -q "https://dlcdn.apache.org/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_2.13.tgz" -P /tmp/
        tar -xzf "/tmp/flink-${FLINK_VERSION}-bin-scala_2.13.tgz" -C "$INSTALL_DIR"
        rm "/tmp/flink-${FLINK_VERSION}-bin-scala_2.13.tgz"
    fi
    
    # Configure flink-conf.yaml
    cat > "${FLINK_HOME}/conf/flink-conf.yaml" <<EOF
jobmanager.rpc.address: ${ECS_IP}
jobmanager.bind-host: ${ECS_IP}
taskmanager.bind-host: ${ECS_IP}
taskmanager.numberOfTaskSlots: 4
parallelism.default: 4
jobmanager.web.port: 8081
EOF
    
    # Configure slaves
    echo "${ECS_IP}" > "${FLINK_HOME}/conf/workers"
    
    # Set environment variables
    echo "export FLINK_HOME=${FLINK_HOME}" >> /etc/profile
    echo "export PATH=\$FLINK_HOME/bin:\$PATH" >> /etc/profile
    source /etc/profile
    
    log_info "Flink ${FLINK_VERSION} installed successfully"
}

# ============================================================
# MQTT (Mosquitto) Configuration
# ============================================================

configure_mosquitto() {
    log_info "Configuring Mosquitto MQTT Broker..."
    
    # Configure mosquitto.conf
    cat > "/etc/mosquitto/mosquitto.conf" <<EOF
listener 1883 ${ECS_IP}
listener 9001 ${ECS_IP}
protocol websockets

allow_anonymous true

persistence true
persistence_location /var/lib/mosquitto/

log_dest file /var/log/mosquitto/mosquitto.log
EOF
    
    # Restart mosquitto service
    systemctl restart mosquitto
    systemctl enable mosquitto
    
    log_info "Mosquitto configured successfully"
}

# ============================================================
# Python Dependencies
# ============================================================

install_python_deps() {
    log_info "Installing Python dependencies..."
    
    pip3 install -q \
        paho-mqtt==2.0.0 \
        kafka-python==2.0.2 \
        happybase==1.2.0 \
        flask==2.3.3 \
        requests==2.31.0 \
        pyspark==3.5.0 \
        && log_info "Python dependencies installed successfully"
}

# ============================================================
# Security Group Configuration
# ============================================================

configure_security_group() {
    log_info "Configuring firewall rules..."
    
    # Allow all required ports
    ufw allow 22/tcp          # SSH
    ufw allow 80/tcp          # HTTP
    ufw allow 443/tcp         # HTTPS
    ufw allow 1883/tcp        # MQTT
    ufw allow 9001/tcp        # MQTT WebSocket
    ufw allow 9092/tcp        # Kafka
    ufw allow 2181/tcp        # ZooKeeper
    ufw allow 9000/tcp        # HDFS
    ufw allow 9870/tcp        # HDFS Web UI
    ufw allow 10000/tcp       # Hive
    ufw allow 10002/tcp       # Hive Thrift
    ufw allow 16000/tcp       # HBase Master
    ufw allow 16010/tcp       # HBase Master UI
    ufw allow 16020/tcp       # HBase Region Server
    ufw allow 16030/tcp       # HBase Region Server UI
    ufw allow 8081/tcp        # Flink UI
    ufw allow 8088/tcp        # YARN UI
    ufw allow 5000/tcp        # Flask Web
    ufw allow 8030/tcp        # YARN Resource Manager
    ufw allow 8032/tcp        # YARN Resource Manager
    ufw allow 49707/tcp       # Hadoop DataNode
    ufw allow 50075/tcp       # HDFS DataNode UI
    
    # Enable firewall
    ufw enable
    ufw status verbose
    
    log_info "Firewall configured successfully"
}

# ============================================================
# Start Services
# ============================================================

start_services() {
    log_info "Starting all services..."
    
    # Start Hadoop
    log_info "Starting Hadoop..."
    "${HADOOP_HOME}/sbin/start-all.sh"
    
    # Wait for HDFS
    sleep 30
    
    # Start HBase
    log_info "Starting HBase..."
    "${HBASE_HOME}/bin/start-hbase.sh"
    
    # Start Kafka (requires ZooKeeper from HBase)
    log_info "Starting Kafka..."
    nohup "${KAFKA_HOME}/bin/kafka-server-start.sh" "${KAFKA_HOME}/config/server.properties" > "${LOG_DIR}/kafka.log" 2>&1 &
    
    # Start Hive Server
    log_info "Starting Hive Server..."
    nohup "${HIVE_HOME}/bin/hiveserver2" > "${LOG_DIR}/hive.log" 2>&1 &
    
    # Start Flink
    log_info "Starting Flink..."
    "${FLINK_HOME}/bin/start-cluster.sh"
    
    # Wait for services to start
    sleep 60
    
    # Create Kafka topics
    log_info "Creating Kafka topics..."
    "${KAFKA_HOME}/bin/kafka-topics.sh" --create --topic sensor_data --bootstrap-server "${ECS_IP}:9092" --partitions 1 --replication-factor 1
    "${KAFKA_HOME}/bin/kafka-topics.sh" --create --topic temperature_alerts --bootstrap-server "${ECS_IP}:9092" --partitions 1 --replication-factor 1
    "${KAFKA_HOME}/bin/kafka-topics.sh" --create --topic humidity_alerts --bootstrap-server "${ECS_IP}:9092" --partitions 1 --replication-factor 1
    
    # Create HBase tables
    log_info "Creating HBase tables..."
    echo -e "create 'sensor_realtime', 'cf'\ncreate 'sensor_stats', 'cf'\ncreate 'sensor_alerts', 'cf'" | "${HBASE_HOME}/bin/hbase" shell
    
    log_info "All services started successfully"
}

# ============================================================
# Main Installation
# ============================================================

main() {
    echo "============================================================"
    echo "Smart Agriculture - ECS Deployment Script"
    echo "============================================================"
    
    # Check root
    check_root
    
    # Create directories
    mkdir -p "$INSTALL_DIR"
    mkdir -p "$DATA_DIR"
    mkdir -p "$LOG_DIR"
    
    # Install dependencies
    install_dependencies
    
    # Install components
    install_java
    install_hadoop
    install_hive
    install_hbase
    install_kafka
    install_flink
    configure_mosquitto
    install_python_deps
    configure_security_group
    
    # Start services
    start_services
    
    echo ""
    echo "============================================================"
    echo "✅ Deployment Complete!"
    echo "============================================================"
    echo ""
    echo "Services:"
    echo "  - MQTT: ${ECS_IP}:1883"
    echo "  - Kafka: ${ECS_IP}:9092"
    echo "  - HDFS: hdfs://${ECS_IP}:9000"
    echo "  - HDFS Web UI: http://${ECS_IP}:9870"
    echo "  - Hive: ${ECS_IP}:10000"
    echo "  - HBase: ${ECS_IP}:9090"
    echo "  - HBase UI: http://${ECS_IP}:16010"
    echo "  - Flink UI: http://${ECS_IP}:8081"
    echo "  - YARN UI: http://${ECS_IP}:8088"
    echo ""
    echo "Next steps:"
    echo "  1. Update config.py with your ECS IP"
    echo "  2. Run: python producer.py"
    echo "  3. Run: python cleaner.py"
    echo "  4. Access Web UI: http://${ECS_IP}:5000"
    echo "============================================================"
}

# Run main
main
