# Flink 流批一体架构 - 快速启动指南

## 🚀 快速运行（无需配置）

### 一键演示

```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM
python flink_stream_batch/run_demo.py
```

这个脚本会模拟完整的 Flink 流批一体流程，无需任何外部依赖。

---

## 📋 完整部署流程

### 前置条件

1. **Java 8+** (必需)
2. **Apache Kafka** 
3. **Apache Flink 1.17+**
4. **Python 3.7+**
5. **Python 库**：`kafka-python`

### 安装依赖

```bash
pip install kafka-python==2.0.2
```

---

## 🔧 详细步骤

### 步骤 1：启动 Zookeeper

```bash
# Linux/Mac
bin/zookeeper-server-start.sh config/zookeeper.properties

# Windows (使用 Docker)
docker run -d --name zookeeper -e ZOOKEEPER_CLIENT_PORT=2181 confluentinc/cp-zookeeper:7.0.0
```

### 步骤 2：启动 Kafka

```bash
# Linux/Mac
bin/kafka-server-start.sh config/server.properties

# Windows (使用 Docker)
docker run -d --name kafka -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 confluentinc/cp-kafka:7.0.0
```

### 步骤 3：创建 Kafka Topic

```bash
# 创建传感器数据 topic
bin/kafka-topics.sh --create \
  --topic sensor_data \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

# 创建告警 topic
bin/kafka-topics.sh --create \
  --topic temperature_alerts \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

# 验证 topic
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### 步骤 4：启动 Flink

```bash
# 启动 Flink 集群
bin/start-cluster.sh

# 验证 Flink 运行
# 访问 http://localhost:8081 查看 Web UI
```

### 步骤 5：启动数据生成器

**终端 1 - 运行生成器:**

```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM\flink_stream_batch
python generator.py
```

**预期输出:**
```
============================================================
Smart Agriculture - Kafka Data Generator
============================================================
[KAFKA] Connected to Kafka at localhost:9092
[START] Press Ctrl+C to stop

[SENT] sensor_001 | Temp:  23.45°C | Humidity: 65.32% | Light: 5421.78 Lux | Partition: 0
[SENT] sensor_002 | Temp:  18.67°C | Humidity: 72.15% | Light: 4876.23 Lux | Partition: 0
...
```

### 步骤 6：启动 Flink SQL 流处理

**终端 2 - 启动 Flink SQL Client:**

```bash
# 进入 Flink 目录
cd $FLINK_HOME

# 启动 SQL Client
bin/sql-client.sh embedded
```

**在 SQL Client 中执行:**

```sql
-- 设置流处理模式
SET execution.runtime-mode = streaming;

-- 执行流处理脚本（先复制 stream.sql 到 Flink 目录）
SOURCE '/path/to/flink_stream_batch/stream.sql';
```

**或者手动执行关键语句:**

```sql
-- 创建 Kafka 源表
CREATE TABLE sensor_kafka_source (
    sensor_id STRING,
    timestamp STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light_intensity DOUBLE,
    event_time AS TO_TIMESTAMP(timestamp),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECONDS
) WITH (
    'connector' = 'kafka',
    'topic' = 'sensor_data',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

-- 查询实时数据
SELECT * FROM sensor_kafka_source LIMIT 10;
```

### 步骤 7：启动 Flink SQL 批处理

**终端 3 - 启动另一个 Flink SQL Client:**

```bash
bin/sql-client.sh embedded
```

**在 SQL Client 中执行:**

```sql
-- 设置批处理模式
SET execution.runtime-mode = batch;

-- 执行批处理脚本
SOURCE '/path/to/flink_stream_batch/batch.sql';
```

---

## 🎯 核心功能演示

### 1. 流处理：实时告警

```sql
-- 5分钟滚动窗口温度告警
INSERT INTO temperature_alerts
SELECT 
    sensor_id,
    TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
    TUMBLE_END(event_time, INTERVAL '5' MINUTE) AS window_end,
    AVG(temperature) AS avg_temperature,
    CASE 
        WHEN AVG(temperature) > 35 THEN 'HIGH_TEMP_ALERT'
        WHEN AVG(temperature) < 5 THEN 'LOW_TEMP_ALERT'
        ELSE 'NORMAL'
    END AS alert_type
FROM sensor_kafka_source
GROUP BY sensor_id, TUMBLE(event_time, INTERVAL '5' MINUTE)
HAVING AVG(temperature) > 35 OR AVG(temperature) < 5;
```

### 2. 批处理：历史分析

```sql
-- 每日统计
SELECT 
    sensor_id,
    dt,
    AVG(humidity) AS avg_humidity,
    AVG(temperature) AS avg_temp,
    COUNT(*) AS record_count
FROM sensor_file_source
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt;
```

---

## 📊 监控和调试

### 监控告警

**终端 4 - 监控 Kafka 告警:**

```bash
bin/kafka-console-consumer.sh \
  --topic temperature_alerts \
  --from-beginning \
  --bootstrap-server localhost:9092
```

**预期输出:**
```json
{"sensor_id":"sensor_001","window_start":"2026-05-09T14:00:00","window_end":"2026-05-09T14:05:00","avg_temperature":38.45,"alert_type":"HIGH_TEMP_ALERT"}
```

### Flink Web UI

访问 http://localhost:8081 查看：

- 任务状态
- 检查点信息
- 指标监控
- Task Manager 状态

### 查看日志

```bash
tail -f log/flink-*-taskmanager-*.log
tail -f log/flink-*-jobmanager-*.log
```

---

## 🔍 常见问题

### 1. Kafka 连接失败

```bash
[ERROR] Cannot connect to Kafka
```

**解决:**
```bash
# 检查 Kafka 是否运行
bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# 重启 Kafka
bin/kafka-server-stop.sh
bin/kafka-server-start.sh config/server.properties
```

### 2. Flink 作业失败

```bash
[ERROR] Job execution failed
```

**解决:**
```bash
# 查看详细错误
tail -100 log/flink-*-jobmanager-*.log

# 检查 TaskManager 状态
# 在 Web UI 中查看 http://localhost:8081
```

### 3. Kafka Topic 不存在

```bash
[ERROR] Unknown topic 'sensor_data'
```

**解决:**
```bash
# 创建 Topic
bin/kafka-topics.sh --create \
  --topic sensor_data \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 4. Flink SQL Client 无法启动

```bash
[ERROR] Cannot find SQL Client
```

**解决:**
```bash
# 检查 FLINK_HOME
echo $FLINK_HOME

# 手动指定路径
bin/sql-client.sh embedded -e "SET execution.runtime-mode = streaming;"
```

---

## 📁 文件清单

| 文件 | 说明 | 大小 | 状态 |
|------|------|------|------|
| `generator.py` | Kafka 数据生成器 | ~4KB | ✅ |
| `stream.sql` | Flink SQL 流处理 | ~9KB | ✅ |
| `batch.sql` | Flink SQL 批处理 | ~12KB | ✅ |
| `run_demo.py` | 演示脚本 | ~8KB | ✅ |
| `README.md` | 详细文档 | ~12KB | ✅ |
| `QUICKSTART.md` | 本文档 | ~8KB | ✅ |

---

## 🧪 测试验证

### 功能测试

```bash
# 1. 运行演示
python flink_stream_batch/run_demo.py

# 2. 检查输出
ls -la flink_stream_batch/output/

# 3. 查看告警
cat flink_stream_batch/output/stream_alerts.json

# 4. 查看统计
cat flink_stream_batch/output/batch_daily_stats.json
```

### 性能测试

```sql
-- 在 Flink SQL Client 中运行
SET execution.runtime-mode = streaming;

-- 监控查询延迟
SELECT 
    COUNT(*) AS records_per_second,
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) AS window
FROM sensor_kafka_source
GROUP BY TUMBLE(event_time, INTERVAL '1' MINUTE);
```

---

## 📈 下一步

1. **查看详细文档**
   ```bash
   cat flink_stream_batch/README.md
   ```

2. **修改代码**
   - 调整告警阈值
   - 添加新的分析指标
   - 修改窗口大小

3. **集成其他系统**
   - 添加 MySQL 结果存储
   - 集成 Elasticsearch
   - 添加 Prometheus 监控

4. **扩展功能**
   - 实时可视化仪表盘
   - 邮件告警通知
   - 自动化控制逻辑

---

## 🎓 学习资源

- [Flink SQL 官方文档](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/dev/table/overview/)
- [Kafka 官方文档](https://kafka.apache.org/documentation/)
- [Flink CDC Connectors](https://ververica.cnparking.com/flink-cdc-connectors/)

---

**提示:** 使用 `run_demo.py` 可以快速验证系统功能，无需配置复杂的 Kafka 和 Flink 环境！

**有问题?** 查看 `README.md` 或运行 `python flink_stream_batch/run_demo.py` 查看演示。
