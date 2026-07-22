"""
Smart Agriculture - Kafka Data Generator
Simulate sensor data and send to Kafka
"""

import json
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import random
import sys
import os
import csv

# Add parent directory to path for config import
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Import configuration
from config import (
    KAFKA_CONFIG,
    VALIDATION_RULES,
    SENSOR_CONFIG
)

# Sensor IDs from config
SENSOR_IDS = SENSOR_CONFIG["ids"]

# Data ranges from config
KAFKA_TOPIC = KAFKA_CONFIG['topic']
TEMP_MIN, TEMP_MAX = VALIDATION_RULES["temperature"]["min"], VALIDATION_RULES["temperature"]["max"]
HUMIDITY_MIN, HUMIDITY_MAX = VALIDATION_RULES["humidity"]["min"], VALIDATION_RULES["humidity"]["max"]
LIGHT_MIN, LIGHT_MAX = VALIDATION_RULES["light_intensity"]["min"], VALIDATION_RULES["light_intensity"]["max"]

CSV_OUTPUT_FILE = "sensor_data.csv"

def write_to_csv(data):
    """Write sensor data to CSV file for dashboard"""
    try:
        with open(CSV_OUTPUT_FILE, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([data['sensor_id'], data['timestamp'], data['temperature'], data['humidity'], data['light_intensity']])
    except Exception as e:
        print(f"[ERROR] Failed to write to CSV: {e}")

def generate_sensor_data(sensor_id):
    """Generate sensor data with random values"""
    timestamp = datetime.now().isoformat()
    temperature = round(random.uniform(TEMP_MIN, TEMP_MAX), 2)
    humidity = round(random.uniform(HUMIDITY_MIN, HUMIDITY_MAX), 2)
    light_intensity = round(random.uniform(LIGHT_MIN, LIGHT_MAX), 2)
    
    return {
        "sensor_id": sensor_id,
        "timestamp": timestamp,
        "temperature": temperature,
        "humidity": humidity,
        "light_intensity": light_intensity
    }

def create_kafka_producer():
    """Create Kafka producer"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            max_block_ms=5000
        )
        print(f"[KAFKA] Connected to Kafka at {KAFKA_CONFIG['bootstrap_servers']}")
        return producer
    except Exception as e:
        print(f"[ERROR] Cannot connect to Kafka: {e}")
        print(f"[TIP] Make sure Kafka is running at {KAFKA_CONFIG['bootstrap_servers']}")
        sys.exit(1)

def send_to_kafka(producer, data):
    """Send data to Kafka topic"""
    try:
        # Send with sensor_id as key for partitioning
        future = producer.send(
            KAFKA_TOPIC,
            key=data['sensor_id'],
            value=data
        )
        # Block for synchronous send (or use async with callback)
        record_metadata = future.get(timeout=10)
        
        print(f"[SENT] {data['sensor_id']} | "
              f"Temp: {data['temperature']:6.2f}C | "
              f"Humidity: {data['humidity']:5.2f}% | "
              f"Light: {data['light_intensity']:7.2f} Lux | "
              f"Partition: {record_metadata.partition}")
        
    except KafkaError as e:
        print(f"[ERROR] Failed to send message: {e}")

def main():
    """Main function to run the generator"""
    print("=" * 70)
    print("Smart Agriculture - Kafka Data Generator")
    print("=" * 70)
    print(f"Kafka Bootstrap Servers: {KAFKA_CONFIG['bootstrap_servers']}")
    print(f"Kafka Topic: {KAFKA_TOPIC}")
    print("=" * 70)
    
    # Create Kafka producer
    producer = create_kafka_producer()
    
    try:
        print("\n[START] Press Ctrl+C to stop\n")
        print("-" * 70)
        
        count = 0
        while True:
            # Generate data for each sensor
            for sensor_id in SENSOR_IDS:
                data = generate_sensor_data(sensor_id)
                send_to_kafka(producer, data)
                write_to_csv(data)
                count += 1
            
            # Flush after each batch
            producer.flush()
            
            # Wait before next batch
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n\n[STOP] Generator stopped by user")
    finally:
        producer.close()
        print(f"[SUMMARY] Total messages sent: {count}")

if __name__ == "__main__":
    main()
