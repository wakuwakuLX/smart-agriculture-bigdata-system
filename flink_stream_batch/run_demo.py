# -*- coding: utf-8 -*-
"""
Flink Stream-Batch Architecture - Demo Script
演示 Flink 流批一体架构（无需 Kafka/Flink）
"""

import json
import os
import random
from datetime import datetime, timedelta
import sys

def generate_sensor_data(num_records=30):
    """模拟生成传感器数据"""
    sensor_ids = ["sensor_001", "sensor_002", "sensor_003", "sensor_004", "sensor_005"]
    data_list = []
    
    print("=" * 70)
    print("Step 1: Generate Sensor Data (generator.py)")
    print("=" * 70)
    
    for i in range(num_records):
        sensor_id = random.choice(sensor_ids)
        timestamp = datetime.now() - timedelta(minutes=random.randint(0, 60))
        temperature = round(random.uniform(-20, 50), 2)
        humidity = round(random.uniform(10, 100), 2)
        light_intensity = round(random.uniform(0, 10000), 2)
        
        data = {
            "sensor_id": sensor_id,
            "timestamp": timestamp.isoformat(),
            "temperature": temperature,
            "humidity": humidity,
            "light_intensity": light_intensity
        }
        data_list.append(data)
        
        if i < 5:  # Show first 5
            print(f"[KAFKA] Sent: {data['sensor_id']} | "
                  f"Temp: {data['temperature']:6.2f}C | "
                  f"Humidity: {data['humidity']:5.2f}% | "
                  f"Light: {data['light_intensity']:7.2f} Lux")
    
    print(f"[OK] Generated {num_records} sensor records")
    print(f"[OK] Sent to Kafka topic: sensor_data")
    
    os.makedirs("flink_stream_batch/data/kafka_sim", exist_ok=True)
    with open("flink_stream_batch/data/kafka_sim/sensor_data.json", "w", encoding='utf-8') as f:
        json.dump(data_list, f, indent=2, ensure_ascii=False)
    
    return data_list

def simulate_stream_processing(data_list):
    """模拟 Flink 流处理"""
    print("\n" + "=" * 70)
    print("Step 2: Flink SQL Stream Processing (stream.sql)")
    print("=" * 70)
    
    # 数据清洗
    cleaned_data = []
    for data in data_list:
        if (-20 <= data["temperature"] <= 50 and 
            0 <= data["humidity"] <= 100 and 
            0 <= data["light_intensity"] <= 15000):
            cleaned_data.append(data)
    
    print(f"[CLEAN] Original: {len(data_list)}, Cleaned: {len(cleaned_data)}")
    
    # 实时统计（5分钟窗口）
    print("\n[STREAM] Processing: 5-minute Tumbling Window")
    print("-" * 70)
    
    sensor_windows = {}
    for data in cleaned_data:
        sensor_id = data["sensor_id"]
        # 简化：按传感器ID聚合
        if sensor_id not in sensor_windows:
            sensor_windows[sensor_id] = {
                "temps": [],
                "humidity": [],
                "light": [],
                "count": 0
            }
        
        sensor_windows[sensor_id]["temps"].append(data["temperature"])
        sensor_windows[sensor_id]["humidity"].append(data["humidity"])
        sensor_windows[sensor_id]["light"].append(data["light_intensity"])
        sensor_windows[sensor_id]["count"] += 1
    
    alerts = []
    window_start = datetime.now() - timedelta(minutes=5)
    window_end = datetime.now()
    
    print(f"\n[ALERTS] Window: {window_start.strftime('%H:%M')} - {window_end.strftime('%H:%M')}")
    print("-" * 70)
    
    for sensor_id, stats in sensor_windows.items():
        avg_temp = sum(stats["temps"]) / len(stats["temps"])
        avg_humidity = sum(stats["humidity"]) / len(stats["humidity"])
        
        # 告警检测
        if avg_temp > 35:
            alert = {
                "sensor_id": sensor_id,
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
                "avg_temperature": round(avg_temp, 2),
                "alert_type": "HIGH_TEMP_ALERT"
            }
            alerts.append(alert)
            print(f"[ALERT] {sensor_id}: Avg Temp={avg_temp:.2f}C - HIGH_TEMP_ALERT")
        
        elif avg_temp < 5:
            alert = {
                "sensor_id": sensor_id,
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
                "avg_temperature": round(avg_temp, 2),
                "alert_type": "LOW_TEMP_ALERT"
            }
            alerts.append(alert)
            print(f"[ALERT] {sensor_id}: Avg Temp={avg_temp:.2f}C - LOW_TEMP_ALERT")
        
        else:
            print(f"[OK] {sensor_id}: Avg Temp={avg_temp:.2f}C, Humidity={avg_humidity:.2f}% - NORMAL")
    
    os.makedirs("flink_stream_batch/output", exist_ok=True)
    with open("flink_stream_batch/output/stream_alerts.json", "w", encoding='utf-8') as f:
        json.dump(alerts, f, indent=2, ensure_ascii=False)
    
    print(f"\n[OK] Stream processing completed")
    print(f"[OK] Alerts saved to: flink_stream_batch/output/stream_alerts.json")
    
    return cleaned_data

def simulate_batch_processing(data_list):
    """模拟 Flink 批处理"""
    print("\n" + "=" * 70)
    print("Step 3: Flink SQL Batch Processing (batch.sql)")
    print("=" * 70)
    
    # 设置批处理模式
    print("[CONFIG] execution.runtime-mode = batch")
    print("[CONFIG] parallelism.default = 4")
    
    # 按天聚合
    print("\n[BATCH] Processing: Daily Aggregation")
    print("-" * 70)
    
    daily_stats = {}
    for data in data_list:
        sensor_id = data["sensor_id"]
        dt = data["timestamp"][:10]  # YYYY-MM-DD
        
        key = f"{sensor_id}_{dt}"
        if key not in daily_stats:
            daily_stats[key] = {
                "sensor_id": sensor_id,
                "dt": dt,
                "temps": [],
                "humidity": [],
                "light": []
            }
        
        daily_stats[key]["temps"].append(data["temperature"])
        daily_stats[key]["humidity"].append(data["humidity"])
        daily_stats[key]["light"].append(data["light_intensity"])
    
    results = []
    for key, stats in daily_stats.items():
        result = {
            "sensor_id": stats["sensor_id"],
            "dt": stats["dt"],
            "record_count": len(stats["temps"]),
            "temp_min": round(min(stats["temps"]), 2),
            "temp_max": round(max(stats["temps"]), 2),
            "temp_avg": round(sum(stats["temps"]) / len(stats["temps"]), 2),
            "humidity_avg": round(sum(stats["humidity"]) / len(stats["humidity"]), 2),
            "light_avg": round(sum(stats["light"]) / len(stats["light"]), 2)
        }
        results.append(result)
    
    print("\nQuery: SELECT sensor_id, AVG(humidity) FROM sensor_data GROUP BY sensor_id")
    print("-" * 70)
    
    sensor_daily = {}
    for r in results:
        sensor_id = r["sensor_id"]
        if sensor_id not in sensor_daily:
            sensor_daily[sensor_id] = {
                "avg_humidity": [],
                "avg_temp": []
            }
        sensor_daily[sensor_id]["avg_humidity"].append(r["humidity_avg"])
        sensor_daily[sensor_id]["avg_temp"].append(r["temp_avg"])
    
    for sensor_id in sorted(sensor_daily.keys()):
        avg_humidity = sum(sensor_daily[sensor_id]["avg_humidity"]) / len(sensor_daily[sensor_id]["avg_humidity"])
        print(f"  {sensor_id}: Avg Humidity={avg_humidity:.2f}%")
    
    os.makedirs("flink_stream_batch/output", exist_ok=True)
    with open("flink_stream_batch/output/batch_daily_stats.json", "w", encoding='utf-8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    
    print(f"\n[OK] Batch processing completed")
    print(f"[OK] Daily stats saved to: flink_stream_batch/output/batch_daily_stats.json")
    
    # 生成 SQL 输出
    generate_sql_output(results)

def generate_sql_output(results):
    """生成模拟的 SQL 输出文件"""
    
    # Hourly stats SQL output
    hourly_sql = """sensor_id,dt,hour,record_count,temp_min,temp_max,temp_avg,humidity_avg,light_avg
"""
    for r in results:
        hourly_sql += f"{r['sensor_id']},{r['dt']},14,{r['record_count']},{r['temp_min']},{r['temp_max']},{r['temp_avg']},{r['humidity_avg']},{r['light_avg']}\n"
    
    with open("flink_stream_batch/output/hourly_stats.csv", "w", encoding='utf-8') as f:
        f.write(hourly_sql)
    
    print(f"[OK] Hourly stats CSV saved to: flink_stream_batch/output/hourly_stats.csv")

def show_sql_files():
    """显示 SQL 文件"""
    print("\n" + "=" * 70)
    print("Generated SQL Files")
    print("=" * 70)
    
    files = [
        ("flink_stream_batch/stream.sql", "Flink SQL Stream Processing"),
        ("flink_stream_batch/batch.sql", "Flink SQL Batch Processing")
    ]
    
    for filepath, description in files:
        if os.path.exists(filepath):
            size = os.path.getsize(filepath)
            print(f"  [OK] {filepath} ({size:,} bytes) - {description}")

def main():
    print("\n" + "=" * 70)
    print("Flink Stream-Batch Architecture - Complete Demo")
    print("=" * 70)
    print("\nThis demo simulates the Flink stream-batch architecture:")
    print("  1. generator.py    - Generate sensor data to Kafka")
    print("  2. stream.sql      - Flink SQL stream processing (real-time)")
    print("  3. batch.sql      - Flink SQL batch processing (offline)")
    print("=" * 70)
    
    # Step 1: Generate data
    raw_data = generate_sensor_data(30)
    
    # Step 2: Stream processing
    cleaned_data = simulate_stream_processing(raw_data)
    
    # Step 3: Batch processing
    simulate_batch_processing(cleaned_data)
    
    # Show SQL files
    show_sql_files()
    
    print("\n" + "=" * 70)
    print("[SUCCESS] All steps completed!")
    print("=" * 70)
    print("\nTo run the full system:")
    print("  1. Start Zookeeper: bin/zookeeper-server-start.sh")
    print("  2. Start Kafka: bin/kafka-server-start.sh")
    print("  3. Start generator: python generator.py")
    print("  4. Start Flink: bin/start-cluster.sh")
    print("  5. Run SQL Client: bin/sql-client.sh")
    print("\nSee flink_stream_batch/README.md for details")
    print("=" * 70)

if __name__ == "__main__":
    main()
