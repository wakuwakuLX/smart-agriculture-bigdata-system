# Lambda Smart Agriculture - Quick Start Guide

## 快速运行（无需配置）

### 方式一：一键演示（推荐）

```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM
python lambda_smart_agri/run_demo.py
```

这个脚本会模拟完整流程，无需任何外部依赖。

---

## 完整部署（需要配置环境）

### 前置条件

1. **Python 3.7+**
2. **Java 8+** (for Hive, HBase)
3. **Mosquitto** (MQTT Broker)
4. **Hadoop HDFS**
5. **Apache Hive**
6. **Apache HBase**

### 安装依赖

```bash
pip install paho-mqtt==2.0.0
pip install happybase==1.2.0
```

### 步骤 1：启动 MQTT Broker

**Linux/Mac:**
```bash
mosquitto
```

**Windows:**
```powershell
# 方式1: 命令行
mosquitto

# 方式2: 服务
net start mosquitto
```

### 步骤 2：生成传感器数据

**终端 1 - 启动数据生成器:**
```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM\lambda_smart_agri
python producer.py
```

**预期输出:**
```
============================================================
Smart Agriculture Producer - MQTT Data Publisher
============================================================
[MQTT] Connected with result code 0
[START] Press Ctrl+C to stop

[  1] sensor_001 | Temp:  23.45°C | Humidity: 65.32% | Light: 5421.78 Lux
[  2] sensor_002 | Temp:  18.67°C | Humidity: 72.15% | Light: 4876.23 Lux
[  3] sensor_003 | Temp:  25.89°C | Humidity: 58.45% | Light: 6123.45 Lux
...
```

### 步骤 3：清洗数据

**终端 2 - 启动数据清洗器:**
```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM\lambda_smart_agri
python cleaner.py
```

**预期输出:**
```
============================================================
Smart Agriculture Cleaner - MQTT Subscriber
============================================================
[MQTT] Connected with result code 0
[MQTT] Subscribed to topic: smart_agriculture/sensors
[START] Cleaning data. Press Ctrl+C to stop.

[CLEAN] sensor_001 - Temp: 23.45°C, Humidity: 65.32%, Light: 5421.78 Lux
[REJECT] sensor_003 - Invalid temperature: 52.3°C
[SAVE] Wrote 10 records to data/raw/2026/05/09/14/sensor_data_20260509_143000.json
...
```

### 步骤 4：Hive 数据分析

**终端 3 - 执行 Hive 查询:**

```bash
# 进入 Hive Beeline
beeline -u jdbc:hive2://localhost:10000

# 或者使用 docker
docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000
```

在 Beeline 中执行:

```sql
-- 创建表
source hive_setup.sql;

-- 查看表
SHOW TABLES;

-- 执行分析查询
source analysis.sql;
```

### 步骤 5：导出到 HBase

在 Beeline 中执行:

```sql
source hive_to_hbase.sql;
```

### 步骤 6：查询 HBase

**终端 4 - 查询实时数据:**
```bash
cd d:\Course_Work\DSJ_Project\DSJ_QM\lambda_smart_agri
python hbase_query.py
```

**预期输出:**
```
============================================================
Smart Agriculture - HBase Query Examples
============================================================
[HBASE] Connected to HBase at localhost:9090

============================================================
Query: Latest data for all sensors
============================================================

Total sensors: 5

[sensor_001] ALERT
  Time: 2026-05-09T14:30:25
  Temperature: 38.67°C
  Humidity: 72.15%
  Light: 4876.23 Lux

[sensor_002] NORMAL
  Time: 2026-05-09T14:30:25
  Temperature: 23.45°C
  Humidity: 65.32%
  Light: 5421.78 Lux
...
```

---

## Docker 环境快速启动

如果使用 Docker Compose:

```bash
# 启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps

# 进入 Hive 容器
docker exec -it hive-server bash

# 在容器内执行 Hive 查询
beeline -u jdbc:hive2://localhost:10000 -f /path/to/hive_setup.sql
```

---

## 常见问题

### 1. MQTT 连接失败
```bash
[ERROR] Cannot connect to MQTT broker
```
**解决:** 启动 Mosquitto
```bash
mosquitto
```

### 2. 权限不足
```bash
Permission denied: data/raw
```
**解决:** 创建目录
```bash
mkdir -p data/raw data/clean
```

### 3. HBase 连接失败
```bash
[ERROR] Cannot connect to HBase
```
**解决:** 确保 HBase 运行
```bash
start-hbase.sh
hbase shell
```

### 4. Python 模块未找到
```bash
ModuleNotFoundError: No module named 'paho'
```
**解决:** 安装依赖
```bash
pip install paho-mqtt==2.0.0
pip install happybase==1.2.0
```

---

## 文件说明

| 文件 | 说明 | 运行方式 |
|------|------|----------|
| `producer.py` | 生成传感器数据并通过 MQTT 发送 | `python producer.py` |
| `cleaner.py` | 订阅 MQTT，清洗数据，保存到文件 | `python cleaner.py` |
| `hive_setup.sql` | 创建 Hive 表 | `beeline -f hive_setup.sql` |
| `analysis.sql` | 执行 Hive 分析查询 | `beeline -f analysis.sql` |
| `hive_to_hbase.sql` | 将 Hive 结果映射到 HBase | `beeline -f hive_to_hbase.sql` |
| `hbase_query.py` | 查询 HBase 实时数据 | `python hbase_query.py` |
| `run_demo.py` | 演示脚本（无需外部依赖） | `python run_demo.py` |

---

## 下一步

1. 查看 `README.md` 了解详细架构
2. 查看 `实验报告.md` 了解实验设计
3. 修改代码添加更多功能
4. 配置真实的大数据环境

---

## 快速参考

### MQTT 命令
```bash
# 发布测试消息
mosquitto_pub -t smart_agriculture/sensors -m '{"sensor_id":"sensor_001","timestamp":"2026-05-09T14:30:00","temperature":23.45,"humidity":65.32,"light_intensity":5421.78}'

# 订阅主题
mosquitto_sub -t smart_agriculture/sensors -v
```

### HBase 命令
```bash
# 连接 HBase
hbase shell

# 列出表
list

# 查看表结构
describe 'sensor_realtime'

# 扫描数据
scan 'sensor_realtime', {LIMIT => 5}
```

### Hive 命令
```bash
# 查看所有表
SHOW TABLES;

# 查看表结构
DESCRIBE sensor_data_cleaned;

# 查看分区
SHOW PARTITIONS sensor_data_cleaned;

# 执行查询
SELECT * FROM sensor_data_cleaned LIMIT 10;
```

---

**提示:** 使用 `run_demo.py` 可以快速验证系统功能，无需配置复杂的分布式环境！
