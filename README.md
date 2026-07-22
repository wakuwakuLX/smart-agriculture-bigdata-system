# 智慧农业大数据处理系统

基于 Lambda 架构和 Flink 流批一体架构的智慧农业传感器数据处理系统，实现数据全生命周期管理。

## 技术栈

- **语言**: Python 3.6+
- **大数据框架**: Hadoop HDFS, Hive 2.3, HBase 2.4, Flink 1.17
- **消息队列**: MQTT (Mosquitto), Kafka
- **可视化**: HTML5 + Chart.js
- **部署**: 阿里云 ECS

## 目录结构

```
DSJ_QM/
├── lambda_smart_agri/           # Lambda架构模块
│   ├── producer.py              # 传感器数据生成（MQTT传输）
│   ├── cleaner.py               # MQTT订阅清洗，写入本地/HDFS
│   ├── hive_setup.sql           # Hive建表语句
│   ├── analysis.sql             # Hive离线分析查询
│   ├── hive_to_hbase.sql        # Hive映射到HBase
│   ├── hbase_query.py           # HBase实时查询示例
│   └── dashboard.html           # Lambda架构可视化界面
├── flink_stream_batch/          # Flink流批一体模块
│   ├── generator.py             # 传感器数据生成（Kafka传输）
│   ├── stream.sql               # Flink SQL流处理脚本
│   ├── batch.sql                # Flink SQL批处理脚本
│   └── dashboard.html           # Flink架构可视化界面
├── config.py                    # 全局配置文件
├── requirements.txt             # Python依赖
├── start-processing.sh          # 服务启动脚本
└── deploy_to_ecs.sh             # ECS部署脚本
```

## 本地部署

### 1. 系统环境要求

- **操作系统**: CentOS 7 / Ubuntu 18.04+
- **Python**: 3.6+
- **Java**: JDK 1.8 (Hadoop/Hive/HBase/Flink依赖)
- **内存**: 至少 8GB (建议 16GB+)
- **硬盘**: 至少 50GB 可用空间

### 2. 大数据组件安装

#### 2.1 安装 Java 8

```bash
# CentOS
yum install -y java-1.8.0-openjdk java-1.8.0-openjdk-devel

# Ubuntu
apt-get install -y openjdk-8-jdk
```

#### 2.2 安装 Hadoop (单机模式)

```bash
# 下载并解压
wget https://archive.apache.org/dist/hadoop/common/hadoop-2.10.2/hadoop-2.10.2.tar.gz
tar -xzf hadoop-2.10.2.tar.gz -C /opt/
ln -s /opt/hadoop-2.10.2 /opt/hadoop

# 配置环境变量
echo "export HADOOP_HOME=/opt/hadoop" >> ~/.bashrc
echo "export PATH=\$PATH:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin" >> ~/.bashrc
source ~/.bashrc

# 修改配置文件
# 修改 etc/hadoop/core-site.xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://localhost:9000</value>
    </property>
</configuration>

# 修改 etc/hadoop/hdfs-site.xml
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>1</value>
    </property>
</configuration>

# 格式化并启动
hdfs namenode -format
start-dfs.sh
```

#### 2.3 安装 Hive

```bash
# 下载并解压
wget https://archive.apache.org/dist/hive/hive-2.3.10/apache-hive-2.3.10-bin.tar.gz
tar -xzf apache-hive-2.3.10-bin.tar.gz -C /opt/
ln -s /opt/apache-hive-2.3.10-bin /opt/hive

# 配置环境变量
echo "export HIVE_HOME=/opt/hive" >> ~/.bashrc
echo "export PATH=\$PATH:\$HIVE_HOME/bin" >> ~/.bashrc
source ~/.bashrc

# 创建 Hive 目录
hdfs dfs -mkdir -p /tmp
hdfs dfs -mkdir -p /user/hive/warehouse
hdfs dfs -chmod 777 /tmp
hdfs dfs -chmod 777 /user/hive/warehouse

# 初始化元数据库
schematool -dbType derby -initSchema
```

#### 2.4 安装 HBase

```bash
# 下载并解压
wget https://archive.apache.org/dist/hbase/hbase-2.4.18/hbase-2.4.18-bin.tar.gz
tar -xzf hbase-2.4.18-bin.tar.gz -C /opt/
ln -s /opt/hbase-2.4.18 /opt/hbase

# 配置环境变量
echo "export HBASE_HOME=/opt/hbase" >> ~/.bashrc
echo "export PATH=\$PATH:\$HBASE_HOME/bin" >> ~/.bashrc
source ~/.bashrc

# 修改配置文件 hbase-site.xml
<configuration>
    <property>
        <name>hbase.rootdir</name>
        <value>hdfs://localhost:9000/hbase</value>
    </property>
    <property>
        <name>hbase.cluster.distributed</name>
        <value>false</value>
    </property>
</configuration>

# 启动 HBase
start-hbase.sh

# 创建表 (HBase Shell)
hbase shell
create 'sensor_realtime', 'cf'
create 'sensor_stats', 'cf'
create 'sensor_alerts', 'cf'
exit
```

#### 2.5 安装 ZooKeeper 和 Kafka

```bash
# 安装 ZooKeeper
wget https://archive.apache.org/dist/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz
tar -xzf apache-zookeeper-3.8.4-bin.tar.gz -C /opt/
ln -s /opt/apache-zookeeper-3.8.4-bin /opt/zookeeper

# 配置 ZooKeeper
cp /opt/zookeeper/conf/zoo_sample.cfg /opt/zookeeper/conf/zoo.cfg

# 启动 ZooKeeper
/opt/zookeeper/bin/zkServer.sh start

# 安装 Kafka
wget https://archive.apache.org/dist/kafka/3.6.1/kafka_2.13-3.6.1.tgz
tar -xzf kafka_2.13-3.6.1.tgz -C /opt/
ln -s /opt/kafka_2.13-3.6.1 /opt/kafka

# 启动 Kafka
/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties &

# 创建 Topic
/opt/kafka/bin/kafka-topics.sh --create --topic sensor-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

#### 2.6 安装 Flink

```bash
# 下载并解压
wget https://archive.apache.org/dist/flink/flink-1.17.2/flink-1.17.2-bin-scala_2.13.tgz
tar -xzf flink-1.17.2-bin-scala_2.13.tgz -C /opt/
ln -s /opt/flink-1.17.2 /opt/flink

# 配置环境变量
echo "export FLINK_HOME=/opt/flink" >> ~/.bashrc
echo "export PATH=\$PATH:\$FLINK_HOME/bin" >> ~/.bashrc
source ~/.bashrc

# 启动 Flink 集群
start-cluster.sh
```

#### 2.7 安装 MQTT (Mosquitto)

```bash
# CentOS
yum install -y epel-release
yum install -y mosquitto mosquitto-clients

# Ubuntu
apt-get install -y mosquitto mosquitto-clients

# 启动服务
systemctl start mosquitto
systemctl enable mosquitto
```

### 3. 配置文件修改

修改 `config.py` 中的服务器地址：

```python
# 本地测试使用 localhost
SERVER_HOST = "localhost"
```

### 4. Python 依赖安装

```bash
pip3 install -r requirements.txt
```

## 启动步骤

### 1. 启动大数据服务

```bash
# 启动 Hadoop
start-dfs.sh

# 启动 HBase
start-hbase.sh

# 启动 ZooKeeper
/opt/zookeeper/bin/zkServer.sh start

# 启动 Kafka
/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties &

# 启动 Flink
start-cluster.sh

# 启动 MQTT
systemctl start mosquitto

# 启动 HBase Thrift (用于 Python 连接)
hbase thrift start &
```

### 2. Lambda架构启动

```bash
# 启动数据生成器（新终端）
cd lambda_smart_agri
python3 producer.py

# 启动数据清洗程序（新终端）
cd lambda_smart_agri
python3 cleaner.py

# 启动可视化界面（新终端）
cd lambda_smart_agri
python3 -m http.server 5000
```

访问: http://localhost:5000/dashboard.html

### 3. Flink流批一体启动

```bash
# 启动数据生成器（新终端）
cd flink_stream_batch
python3 generator.py

# 启动可视化界面（新终端）
cd flink_stream_batch
python3 -m http.server 5001
```

访问: http://localhost:5001/dashboard.html

### 4. Hive离线分析

```bash
# 创建表
hive -f lambda_smart_agri/hive_setup.sql

# 执行分析
hive -f lambda_smart_agri/analysis.sql

# 导入HBase
hive -f lambda_smart_agri/hive_to_hbase.sql

# 查询HBase
python3 lambda_smart_agri/hbase_query.py
```

### 5. Flink SQL 执行

```bash
# 启动 Flink SQL Client
flink sql-client embedded

# 执行流处理
sql> RUN /opt/my-project/DSJ_QM/flink_stream_batch/stream.sql;

# 执行批处理
sql> SET 'execution.runtime-mode' = 'batch';
sql> RUN /opt/my-project/DSJ_QM/flink_stream_batch/batch.sql;
```

## 项目亮点

- **双架构对比**: 同时实现 Lambda 架构和 Flink 流批一体架构，便于对比学习
- **全链路数据处理**: 覆盖数据生成、传输、清洗、存储、分析、可视化全流程
- **实时可视化**: 支持 3 秒自动刷新的实时仪表盘，展示传感器数据和趋势
- **告警机制**: 基于时间窗口的异常数据告警（温度/湿度/光照）
- **分区存储**: HDFS 按年/月/日/时分区存储，优化查询性能
- **Hive-HBase 集成**: 通过 HBaseStorageHandler 实现离线分析结果实时查询

## 待优化点

- 目前仅支持单机部署，未实现分布式集群模式
- 可视化界面使用简单 HTTP 服务器，未使用专业 Web 框架
- 缺少完整的权限控制和认证机制
- 数据量较大时需优化 Hive 查询性能（添加索引、分区裁剪）
- 监控告警仅支持终端输出，未接入短信/邮件通知