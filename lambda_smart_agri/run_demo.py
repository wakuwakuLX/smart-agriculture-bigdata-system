# -*- coding: utf-8 -*-
"""
Lambda Smart Agriculture - Demo Script
演示完整的 Lambda 架构流程（无需 MQTT/HBase/Hive）
"""

import json
import os
import csv
from datetime import datetime, timedelta
import random

def generate_sensor_data(num_records=50):
    """模拟生成传感器数据"""
    sensor_ids = ["sensor_001", "sensor_002", "sensor_003", "sensor_004", "sensor_005"]
    data_list = []
    
    print("=" * 60)
    print("Step 1: Generate Sensor Data (producer.py)")
    print("=" * 60)
    
    for i in range(num_records):
        sensor_id = random.choice(sensor_ids)
        timestamp = datetime.now() - timedelta(hours=random.randint(0, 24))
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
    
    os.makedirs("lambda_smart_agri/data/raw", exist_ok=True)
    with open("lambda_smart_agri/data/raw/sensor_data_raw.json", "w", encoding='utf-8') as f:
        json.dump(data_list, f, indent=2, ensure_ascii=False)
    
    print(f"[OK] Generated {num_records} sensor records")
    print(f"[OK] Saved to: lambda_smart_agri/data/raw/sensor_data_raw.json")
    
    return data_list

def clean_data(data_list):
    """清洗数据"""
    print("\n" + "=" * 60)
    print("Step 2: Clean Data (cleaner.py)")
    print("=" * 60)
    
    cleaned_data = []
    rejected_count = 0
    
    for data in data_list:
        temp = data["temperature"]
        humidity = data["humidity"]
        light = data["light_intensity"]
        
        if (-20 <= temp <= 50) and (0 <= humidity <= 100) and (0 <= light <= 15000):
            cleaned_data.append(data)
        else:
            rejected_count += 1
    
    os.makedirs("lambda_smart_agri/data/clean", exist_ok=True)
    with open("lambda_smart_agri/data/clean/sensor_data_cleaned.json", "w", encoding='utf-8') as f:
        json.dump(cleaned_data, f, indent=2, ensure_ascii=False)
    
    csv_file = "lambda_smart_agri/data/clean/sensor_data_cleaned.csv"
    with open(csv_file, "w", newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(["sensor_id", "timestamp", "temperature", "humidity", "light_intensity"])
        for data in cleaned_data:
            writer.writerow([
                data["sensor_id"],
                data["timestamp"],
                data["temperature"],
                data["humidity"],
                data["light_intensity"]
            ])
    
    print(f"[OK] Original: {len(data_list)} records")
    print(f"[OK] Cleaned: {len(cleaned_data)} records")
    print(f"[OK] Rejected: {rejected_count} records")
    print(f"[OK] CSV saved to: {csv_file}")

def hive_analysis(data_list):
    """模拟 Hive 分析"""
    print("\n" + "=" * 60)
    print("Step 3: Hive Analysis (analysis.sql)")
    print("=" * 60)
    
    sensor_stats = {}
    for data in data_list:
        sensor_id = data["sensor_id"]
        if sensor_id not in sensor_stats:
            sensor_stats[sensor_id] = {"temps": [], "humidity": [], "light": []}
        
        sensor_stats[sensor_id]["temps"].append(data["temperature"])
        sensor_stats[sensor_id]["humidity"].append(data["humidity"])
        sensor_stats[sensor_id]["light"].append(data["light_intensity"])
    
    results = []
    for sensor_id, stats in sensor_stats.items():
        results.append({
            "sensor_id": sensor_id,
            "temp_avg": round(sum(stats["temps"]) / len(stats["temps"]), 2),
            "humidity_avg": round(sum(stats["humidity"]) / len(stats["humidity"]), 2),
            "light_avg": round(sum(stats["light"]) / len(stats["light"]), 2)
        })
    
    os.makedirs("lambda_smart_agri/output", exist_ok=True)
    with open("lambda_smart_agri/output/hive_analysis_results.json", "w", encoding='utf-8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    
    print("\nQuery: SELECT sensor_id, AVG(humidity) FROM sensor_data_cleaned GROUP BY sensor_id")
    print("-" * 60)
    for r in results:
        print(f"  {r['sensor_id']}: Avg Temp={r['temp_avg']}°C, Avg Humidity={r['humidity_avg']}%, Avg Light={r['light_avg']}")
    
    print("\n[OK] Results saved to: lambda_smart_agri/output/hive_analysis_results.json")

def hbase_query(data_list):
    """模拟 HBase 查询"""
    print("\n" + "=" * 60)
    print("Step 4: HBase Query (hbase_query.py)")
    print("=" * 60)
    
    sensor_data = {}
    for data in data_list:
        sensor_id = data["sensor_id"]
        if sensor_id not in sensor_data or data["timestamp"] > sensor_data[sensor_id]["timestamp"]:
            sensor_data[sensor_id] = data
    
    print("\nQuery: Get latest sensor data")
    print("-" * 60)
    for sensor_id, data in sorted(sensor_data.items()):
        status = "ALERT" if data["temperature"] > 35 or data["temperature"] < 5 else "NORMAL"
        print(f"[{status}] {sensor_id}: Temp={data['temperature']}°C, "
              f"Humidity={data['humidity']}%, Light={data['light_intensity']} Lux")
    
    with open("lambda_smart_agri/output/hbase_query_results.json", "w", encoding='utf-8') as f:
        json.dump(sensor_data, f, indent=2, ensure_ascii=False)
    
    print("\n[OK] Results saved to: lambda_smart_agri/output/hbase_query_results.json")

def generate_sql_files():
    """生成 SQL 示例"""
    print("\n" + "=" * 60)
    print("Generated SQL Files")
    print("=" * 60)
    
    files = [
        ("lambda_smart_agri/hive_setup.sql", "Hive table definitions"),
        ("lambda_smart_agri/analysis.sql", "Hive analysis queries"),
        ("lambda_smart_agri/hive_to_hbase.sql", "Hive to HBase mapping")
    ]
    
    for filepath, description in files:
        if os.path.exists(filepath):
            size = os.path.getsize(filepath)
            print(f"  [OK] {filepath} ({size} bytes) - {description}")

def main():
    print("\n" + "=" * 60)
    print("Lambda Smart Agriculture - Complete Demo")
    print("=" * 60)
    print("\nThis demo simulates the complete Lambda architecture:")
    print("  1. producer.py    - Generate sensor data")
    print("  2. cleaner.py     - Clean and validate data")
    print("  3. analysis.sql   - Hive offline analysis")
    print("  4. hbase_query.py - HBase real-time query")
    print("=" * 60)
    
    # Generate data
    raw_data = generate_sensor_data(50)
    
    # Clean data
    clean_data(raw_data)
    
    # Hive analysis
    hive_analysis(raw_data)
    
    # HBase query
    hbase_query(raw_data)
    
    # Show SQL files
    generate_sql_files()
    
    print("\n" + "=" * 60)
    print("[SUCCESS] All steps completed!")
    print("=" * 60)
    print("\nTo run the full system:")
    print("  1. Start MQTT broker: mosquitto")
    print("  2. Start producer: python producer.py")
    print("  3. Start cleaner: python cleaner.py")
    print("  4. Run Hive queries: beeline -f hive_setup.sql")
    print("  5. Query HBase: python hbase_query.py")
    print("\nSee lambda_smart_agri/README.md for details")
    print("=" * 60)

if __name__ == "__main__":
    main()
