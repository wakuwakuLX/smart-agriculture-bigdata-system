# Flink Stream-Batch Architecture for Smart Agriculture

基于 Flink 流批一体架构的智慧农业大数据处理系统。

## 项目结构

```
flink_stream_batch/
├── generator.py      # 传感器数据生成，发送至 Kafka
├── stream.sql        # Flink SQL 流处理脚本（实时清洗 + 告警）
├── batch.sql         # Flink SQL 批处理脚本（历史数据离线分析）
├── run_demo.py       # 演示脚本（无需 Kafka/Flink）
└── README.md         # 项目说明
```

## 系统架构

### Flink 流批一体架构

```
数据生成 → Kafka → Flink SQL → 实时清洗 → 流处理（告警）/ 批处理（分析）
                        ↓
              ┌────────┴────────┐
              ↓                 ↓
        流处理模式          批处理模式
        实时告警           历史分析
```

### 数据流

1. **数据生成** (generator.py)
   - 模拟 5 个传感器的实时数据
   - 通过 Kafka 协议发送到 Kafka 集群
   - 数据包含：传感器ID、时间戳、温度、湿度、光照

2. **流处理** (stream.sql)
   - 订阅 Kafka Topic 获取实时数据
   - 使用 Flink SQL 进行数据清洗
   - 实时告警检测（温度、湿度异常）
   - 滑动窗口和滚动窗口分析

3. **批处理** (batch.sql)
   - 从 HDFS 读取历史数据
   - 使用 Flink SQL 进行离线分析
   - 小时级、天级统计
   - 数据导出到 HDFS

## 快速开始

### 前置条件

- Python 3.7+
- Apache Kafka
- Apache Flink 1.17+
- Java 8+
- Python 库：`kafka-python`

### 安装依赖

```bash
pip install kafka-python==2.0.2
```

### 启动 Kafka

```bash
# 启动 Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# 启动 Kafka（另一个终端）
bin/kafka-server-start.sh config/server.properties
```

### 创建 Kafka Topic

```bash
bin/kafka-topics.sh --create \
  --topic sensor_data \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

bin/kafka-topics.sh --create \
  --topic temperature_alerts \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 运行步骤

#### 1. 启动数据生成器

```bash
python generator.py
```

输出示例：
```
============================================================
Smart Agriculture - Kafka Data Generator
============================================================
[KAFKA] Connected to Kafka at localhost:9092
[START] Press Ctrl+C to stop

[SENT] sensor_001 | Temp:  23.45°C | Humidity: 65.32% | Light: 5421.78 Lux | Partition: 0
[SENT] sensor_002 | Temp:  18.67°C | Humidity: 72.15% | Light: 4876.23 Lux | Partition: 0
[SENT] sensor_003 | Temp:  25.89°C | Humidity: 58.45% | Light: 6123.45 Lux | Partition: 0
...
```

#### 2. 启动 Flink SQL 流处理

```bash
# 进入 Flink SQL Client
bin/sql-client.sh embedded

# 设置流处理模式
SET execution.runtime-mode = streaming;

# 执行流处理脚本
SOURCE 'stream.sql';
```

#### 3. 启动 Flink SQL 批处理

```bash
# 进入 Flink SQL Client（新窗口）
bin/sql-client.sh embedded

# 设置批处理模式
SET execution.runtime-mode = batch;

# 执行批处理脚本
SOURCE 'batch.sql';
```

#### 4. 监控告警

```bash
# 监控温度告警
bin/kafka-console-consumer.sh \
  --topic temperature_alerts \
  --from-beginning \
  --bootstrap-server localhost:9092
```

## 核心功能

### 流处理功能

| 功能 | SQL 操作 | 说明 |
|------|---------|------|
| 数据清洗 | WHERE 子句 | 过滤异常值 |
| 温度告警 | TUMBLE + CASE | 5分钟窗口高温/低温检测 |
| 湿度告警 | TUMBLE + CASE | 5分钟窗口高湿/低湿检测 |
| 实时统计 | TUMBLE + AVG | 1分钟窗口统计 |
| 异常变化检测 | LAG + OVER | 检测温度突变 |

### 批处理功能

| 功能 | SQL 操作 | 说明 |
|------|---------|------|
| 小时统计 | GROUP BY + AVG | 每小时聚合 |
| 天统计 | GROUP BY + AVG | 每天聚合 |
| 异常检测 | HAVING + CASE | 温度/湿度异常 |
| 趋势分析 | LAG + OVER | 日趋势对比 |
| 相关性分析 | CORR | 指标相关性 |
| 百分位分析 | PERCENTILE_CONT | 数据分布 |

## 数据说明

### 传感器数据格式

```json
{
  "sensor_id": "sensor_001",
  "timestamp": "2026-05-09T14:30:25.123",
  "temperature": 23.45,
  "humidity": 65.32,
  "light_intensity": 5421.78
}
```

### 数据范围

| 字段 | 最小值 | 最大值 | 单位 | 异常阈值 |
|------|--------|--------|------|----------|
| temperature | -20 | 50 | °C | >35, <5 |
| humidity | 0 | 100 | % | >90, <20 |
| light_intensity | 0 | 15000 | Lux | >10000 |

### 告警类型

| 告警类型 | 条件 | 窗口大小 | 严重程度 |
|----------|------|----------|----------|
| HIGH_TEMP_ALERT | 温度 > 35°C | 5分钟 | 高 |
| LOW_TEMP_ALERT | 温度 < 5°C | 5分钟 | 高 |
| HIGH_HUMIDITY_ALERT | 湿度 > 90% | 5分钟 | 中 |
| LOW_HUMIDITY_ALERT | 湿度 < 20% | 5分钟 | 中 |
| RAPID_CHANGE_ALERT | 温度变化 > 10°C | 连续 | 高 |

## Flink SQL 特性

### 窗口函数

```sql
-- 滚动窗口 (Tumbling Window)
TUMBLE(event_time, INTERVAL '5' MINUTE)

-- 滑动窗口 (Sliding Window)
HOP(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE)

-- 会话窗口 (Session Window)
SESSION(event_time, INTERVAL '10' MINUTE)
```

### 时间特性

```sql
-- 事件时间 (Event Time)
WATERMARK FOR event_time AS event_time - INTERVAL '10' SECONDS

-- 处理时间 (Processing Time)
PROCTIME() AS process_time
```

### 分析函数

```sql
-- LAG (获取上一行)
LAG(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time)

-- LEAD (获取下一行)
LEAD(temperature) OVER (PARTITION BY sensor_id ORDER BY event_time)

-- 聚合统计
AVG(), MIN(), MAX(), COUNT(), STDDEV(), CORR()
```

## 性能优化

### 流处理优化

1. **检查点设置**
   ```sql
   SET pipeline.checkpointing.interval = 30 sec;
   ```

2. **并行度调整**
   ```sql
   SET parallelism.default = 4;
   ```

3. **水印策略**
   ```sql
   WATERMARK FOR event_time AS event_time - INTERVAL '10' SECONDS
   ```

### 批处理优化

1. ** shuffle 模式**
   ```sql
   SET execution.batch.shuffle-mode = ALL_EDGES_Partitioned;
   ```

2. **内存配置**
   ```sql
   SET taskmanager.memory.processing.size = 1024m;
   ```

3. **结果分区**
   ```sql
   SET table.planner = blink;  -- 使用 Blink planner
   ```

## 监控与调试

### Flink Web UI

访问 `http://localhost:8081` 查看：
- 任务状态
- 检查点信息
- 指标监控
- 日志查看

### Kafka Consumer

```bash
# 监控传感器数据
kafka-console-consumer.sh --topic sensor_data --from-beginning --bootstrap-server localhost:9092

# 监控温度告警
kafka-console-consumer.sh --topic temperature_alerts --from-beginning --bootstrap-server localhost:9092
```

### Flink SQL CLI

```sql
-- 查看所有表
SHOW TABLES;

-- 查看函数
SHOW FUNCTIONS;

-- 查看作业
SELECT * FROM information_schema.runtimes;

-- 监控查询
SELECT * FROM temperature_alerts;
```

## 故障排除

### Kafka 连接失败

```bash
[ERROR] Cannot connect to Kafka
```

**解决：** 确保 Kafka 运行
```bash
bin/kafka-server-start.sh config/server.properties
```

### Flink 作业失败

```bash
[ERROR] Job execution failed
```

**解决：** 检查日志
```bash
tail -f log/flink-*-taskmanager-*.log
```

### 数据延迟

**解决：** 调整窗口和水印
```sql
WATERMARK FOR event_time AS event_time - INTERVAL '30' SECONDS
```

## 扩展功能

### 1. 实时可视化

```python
# 使用 Flask + SocketIO
from flask import Flask
from flask_socketio import SocketIO, emit

app = Flask(__name__)
socketio = SocketIO(app)

@app.route('/')
def index():
    return render_template('dashboard.html')

@socketio.on('connect')
def handle_connect():
    # Subscribe to alert stream
    pass
```

### 2. 邮件告警

```sql
-- 使用 Flink Connector 发送邮件
CREATE TABLE email_sink (
    to_address STRING,
    subject STRING,
    body STRING
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:mysql://localhost:3306/alerts',
    'table-name' = 'email_queue'
);
```

### 3. 自动化控制

```python
# 温度过高自动开启通风
if avg_temp > 35:
    send_command('ventilation', 'on')
```

## 参考资料

- [Apache Flink Documentation](https://flink.apache.org/)
- [Flink SQL Reference](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/dev/table/overview/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Flink CDC](https://ververica.cnparking.com/flink-cdc-connectors/)

## 许可证

MIT License

## 作者

课程设计 - 智慧农业大数据处理系统 - Flink 流批一体架构
