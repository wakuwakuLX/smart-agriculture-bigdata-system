# Smart Agriculture - Lambda Architecture

基于 Lambda 架构的智慧农业大数据处理系统，结合 Hive 离线批处理和 HBase 实时查询。

## 项目结构

```
lambda_smart_agri/
├── producer.py          # 模拟传感器数据，通过 MQTT 发送
├── cleaner.py           # 订阅 MQTT 进行清洗，存入本地/HDFS
├── hive_setup.sql       # Hive 建表语句
├── analysis.sql         # Hive 离线分析查询
├── hive_to_hbase.sql    # Hive 映射到 HBase
├── hbase_query.py       # 实时查询 HBase 示例
└── README.md            # 项目说明
```

## 系统架构

### Lambda 架构

```
数据生成 → MQTT传输 → 数据清洗 → 存储 → 分析 → 查询
                              ↓
                     ┌────────┴────────┐
                     ↓                 ↓
               Hive (离线)         HBase (实时)
               批处理分析          毫秒级查询
```

### 数据流

1. **数据生成** (producer.py)
   - 模拟 5 个传感器的实时数据
   - 通过 MQTT 协议发送到服务器
   - 数据包含：传感器ID、时间戳、温度、湿度、光照

2. **数据清洗** (cleaner.py)
   - 订阅 MQTT 主题获取数据
   - 验证数据范围（温度、湿度、光照）
   - 过滤异常值和缺失值
   - 批量写入本地文件

3. **Hive 离线分析** (hive_setup.sql, analysis.sql)
   - 创建外部表映射 HDFS 数据
   - 按日期和小时分区
   - 执行统计分析（小时、天、月）
   - 检测温度和湿度异常

4. **HBase 实时查询** (hive_to_hbase.sql, hbase_query.py)
   - 将 Hive 结果映射到 HBase
   - 支持毫秒级数据查询
   - 高并发读取

## 快速开始

### 前置条件

- Python 3.7+
- Mosquitto (MQTT Broker)
- Java 8+
- Hadoop HDFS
- Apache Hive
- Apache HBase
- Python 库：`paho-mqtt`, `happybase`

### 安装依赖

```bash
pip install paho-mqtt==2.0.0
pip install happybase==1.2.0
```

### 启动 MQTT Broker

```bash
# Linux/Mac
mosquitto

# Windows
net start mosquitto
```

### 运行步骤

#### 1. 启动数据生成器

```bash
python producer.py
```

输出示例：
```
============================================================
Smart Agriculture Producer - MQTT Data Publisher
============================================================
[MQTT] Connecting to localhost:1883...
[MQTT] Connected with result code 0
[MQTT] Successfully connected to broker
[MQTT] Publishing to topic: smart_agriculture/sensors
[START] Press Ctrl+C to stop

[  1] sensor_001 | Temp:  23.45°C | Humidity: 65.32% | Light: 5421.78 Lux
[  2] sensor_002 | Temp:  18.67°C | Humidity: 72.15% | Light: 4876.23 Lux
...
```

#### 2. 启动数据清洗器（新终端）

```bash
python cleaner.py
```

输出示例：
```
============================================================
Smart Agriculture Cleaner - MQTT Subscriber
============================================================
[MQTT] Connecting to localhost:1883...
[MQTT] Connected with result code 0
[MQTT] Subscribed to topic: smart_agriculture/sensors
[START] Cleaning data. Press Ctrl+C to stop.

[CLEAN] sensor_001 - Temp: 23.45°C, Humidity: 65.32%, Light: 5421.78 Lux
[REJECT] sensor_003 - Invalid temperature: 52.3°C
[SAVE] Wrote 10 records to data/raw/2026/05/09/14/sensor_data_20260509_143000.json
...
```

#### 3. 创建 Hive 表

```bash
# 在 Hive Beeline 中执行
beeline -u jdbc:hive2://localhost:10000 -f hive_setup.sql
```

#### 4. 执行数据分析

```bash
beeline -u jdbc:hive2://localhost:10000 -f analysis.sql
```

示例查询：
```sql
-- 查看各传感器平均湿度
SELECT sensor_id, AVG(humidity) AS avg_humidity
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id;

-- 检测高温告警
SELECT sensor_id, dt, hour, AVG(temperature) AS avg_temp
FROM sensor_data_cleaned
WHERE dt = '2026-05-09'
GROUP BY sensor_id, dt, hour
HAVING AVG(temperature) > 35;
```

#### 5. 导出数据到 HBase

```bash
beeline -u jdbc:hive2://localhost:10000 -f hive_to_hbase.sql
```

#### 6. 查询 HBase

```bash
python hbase_query.py
```

输出示例：
```
============================================================
Smart Agriculture - HBase Query Examples
============================================================
[HBASE] Connected to HBase at localhost:9090
[HBASE] Tables: ['sensor_realtime', 'sensor_stats', 'sensor_alerts']

============================================================
Query: Latest data for all sensors
============================================================

Total sensors: 5

[sensor_001] NORMAL
  Time: 2026-05-09T14:30:25
  Temperature: 23.45°C
  Humidity: 65.32%
  Light: 5421.78 Lux

[sensor_002] ALERT
  Time: 2026-05-09T14:30:25
  Temperature: 38.67°C
  Humidity: 72.15%
  Light: 4876.23 Lux
```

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

| 字段 | 最小值 | 最大值 | 单位 |
|------|--------|--------|------|
| temperature | -20 | 50 | °C |
| humidity | 0 | 100 | % |
| light_intensity | 0 | 15000 | Lux |

### 告警规则

| 告警类型 | 条件 | 严重程度 |
|----------|------|----------|
| HIGH_TEMP | 温度 > 35°C | 高 |
| LOW_TEMP | 温度 < 5°C | 高 |
| HIGH_HUMIDITY | 湿度 > 90% | 中 |
| LOW_HUMIDITY | 湿度 < 20% | 中 |

## Hive 表说明

### sensor_data_raw
- 用途：存储从 HDFS 导入的原始数据
- 格式：CSV
- 路径：`/data/raw`

### sensor_data_cleaned
- 用途：存储清洗后的数据
- 分区：按日期(dt)和小时(hour)
- 路径：`/data/clean`

### sensor_hourly_stats
- 用途：每小时统计
- 存储格式：ORC
- 字段：最小值、最大值、平均值

### sensor_daily_stats
- 用途：每天统计
- 存储格式：ORC
- 字段：记录数、最大值、最小值、平均值

## HBase 表说明

### sensor_realtime
- 用途：实时传感器数据
- Rowkey：`sensor_id_timestamp`
- 列族：`cf`
- 列：sensor_id, timestamp, temperature, humidity, light_intensity

### sensor_stats
- 用途：每小时统计
- Rowkey：`sensor_id_date_hour`
- 列族：`cf`
- 列：sensor_id, dt, hour, avg_temp, avg_humidity, avg_light

### sensor_alerts
- 用途：告警记录
- Rowkey：`sensor_id_date_hour_type`
- 列族：`cf`
- 列：sensor_id, alert_type, dt, hour, value, alert_time

## 性能指标

### Hive 查询性能
- 小规模数据（< 1GB）：秒级
- 中等规模（1-10GB）：分钟级
- 大规模（> 10GB）：数分钟到数小时

### HBase 查询性能
- 单行查询：毫秒级
- 范围扫描：毫秒到秒级
- 支持高并发读取

## 故障排除

### MQTT 连接失败
```
[ERROR] Cannot connect to MQTT broker. Make sure Mosquitto is running.
```
解决：启动 Mosquitto
```bash
mosquitto
```

### HBase 连接失败
```
[ERROR] Cannot connect to HBase
```
解决：确保 HBase 服务运行
```bash
start-hbase.sh
hbase shell
```

### Hive 查询无数据
检查数据是否正确加载：
```sql
SELECT COUNT(*) FROM sensor_data_raw;
SELECT COUNT(*) FROM sensor_data_cleaned;
```

## 扩展功能

1. **实时监控仪表盘**
   - 使用 Flask + ECharts
   - 实时展示传感器数据
   - 自动告警通知

2. **数据可视化**
   - 温度趋势图
   - 湿度分布图
   - 多传感器对比

3. **自动化控制**
   - 温度过高自动开启通风
   - 湿度过低自动灌溉
   - 光照不足自动补光

## 参考资料

- [Apache Hive Documentation](https://hive.apache.org/)
- [Apache HBase Reference Guide](https://hbase.apache.org/book.html)
- [MQTT Protocol](https://mqtt.org/)
- [Paho Python Client](https://eclipse.dev/paho/index.php?page=clients/python/index.php)

## 作者

课程设计 - 智慧农业大数据处理系统

## 许可证

MIT License
