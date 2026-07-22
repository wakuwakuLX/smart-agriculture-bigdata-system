"""
Smart Agriculture - Cleaner
Subscribe MQTT, clean data, and save to local/HDFS
"""

import paho.mqtt.client as mqtt
import json
import os
from datetime import datetime
from collections import deque
import sys

# Add parent directory to path for config import
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Import configuration
from config import (
    MQTT_CONFIG,
    VALIDATION_RULES,
    DATA_PATHS,
    LOG_CONFIG
)

# Local storage path
LOCAL_OUTPUT_DIR = DATA_PATHS["lambda_clean"]
HDFS_OUTPUT_DIR = DATA_PATHS["hdfs_clean"]

# Data validation ranges from config
TEMP_MIN, TEMP_MAX = VALIDATION_RULES["temperature"]["min"], VALIDATION_RULES["temperature"]["max"]
HUMIDITY_MIN, HUMIDITY_MAX = VALIDATION_RULES["humidity"]["min"], VALIDATION_RULES["humidity"]["max"]
LIGHT_MIN, LIGHT_MAX = VALIDATION_RULES["light_intensity"]["min"], VALIDATION_RULES["light_intensity"]["max"]

# Batch processing settings
BATCH_SIZE = 10
BUFFER_DIR = "data/buffer"

class DataCleaner:
    """Data cleaning and validation"""
    
    @staticmethod
    def is_valid_temperature(temp):
        """Check if temperature is within valid range"""
        return TEMP_MIN <= temp <= TEMP_MAX
    
    @staticmethod
    def is_valid_humidity(humidity):
        """Check if humidity is within valid range"""
        return HUMIDITY_MIN <= humidity <= HUMIDITY_MAX
    
    @staticmethod
    def is_valid_light(light):
        """Check if light intensity is within valid range"""
        return LIGHT_MIN <= light <= LIGHT_MAX
    
    @staticmethod
    def clean(data):
        """Clean and validate sensor data"""
        try:
            # Check required fields
            required_fields = ["sensor_id", "timestamp", "temperature", "humidity", "light_intensity"]
            for field in required_fields:
                if field not in data:
                    return None, f"Missing field: {field}"
            
            # Validate ranges
            temp = data["temperature"]
            humidity = data["humidity"]
            light = data["light_intensity"]
            
            if not DataCleaner.is_valid_temperature(temp):
                return None, f"Invalid temperature: {temp}"
            
            if not DataCleaner.is_valid_humidity(humidity):
                return None, f"Invalid humidity: {humidity}"
            
            if not DataCleaner.is_valid_light(light):
                return None, f"Invalid light intensity: {light}"
            
            # Return cleaned data
            return {
                "sensor_id": data["sensor_id"],
                "timestamp": data["timestamp"],
                "temperature": round(temp, 2),
                "humidity": round(humidity, 2),
                "light_intensity": round(light, 2)
            }, "Valid"
            
        except Exception as e:
            return None, f"Error: {e}"

class DataWriter:
    """Write cleaned data to local storage"""
    
    def __init__(self, output_dir):
        self.output_dir = output_dir
        self.buffer = deque(maxlen=1000)
        self.batch_size = BATCH_SIZE
        self.count = 0
        
    def add(self, data):
        """Add data to buffer"""
        self.buffer.append(data)
        self.count += 1
        
    def should_flush(self):
        """Check if buffer should be flushed"""
        return len(self.buffer) >= self.batch_size
    
    def save_to_file(self):
        """Save buffered data to file"""
        if not self.buffer:
            return
        
        # Create directory with date hierarchy
        now = datetime.now()
        date_path = now.strftime("%Y/%m/%d/%H")
        dir_path = os.path.join(self.output_dir, date_path)
        os.makedirs(dir_path, exist_ok=True)
        
        # Generate filename with timestamp
        filename = f"sensor_data_{now.strftime('%Y%m%d_%H%M%S')}.json"
        filepath = os.path.join(dir_path, filename)
        
        # Write data
        with open(filepath, "w") as f:
            json.dump(list(self.buffer), f, indent=2)
        
        print(f"[SAVE] Wrote {len(self.buffer)} records to {filepath}")
        
        # Also save to CSV for dashboard (in dashboard directory)
        dashboard_csv_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'sensor_data_cleaned.csv')
        with open(dashboard_csv_path, 'a') as cf:
            for data in self.buffer:
                cf.write(f"{data['sensor_id']},{data['timestamp']},{data['temperature']},{data['humidity']},{data['light_intensity']}\n")
        
        # Clear buffer
        self.buffer.clear()
    
    def get_total_count(self):
        """Get total records processed"""
        return self.count

# Global data writer
writer = DataWriter(LOCAL_OUTPUT_DIR)

def on_connect(client, userdata, flags, rc):
    """Callback when connected to MQTT broker"""
    print(f"[MQTT] Connected with result code {rc}")
    if rc == 0:
        print(f"[MQTT] Subscribed to topic: {MQTT_CONFIG['topic']}")
        client.subscribe(MQTT_CONFIG['topic'])
    else:
        print(f"[MQTT] Connection failed with code {rc}")

def on_message(client, userdata, msg):
    """Callback when message is received"""
    try:
        # Parse JSON data
        payload = json.loads(msg.payload.decode())
        
        # Clean data
        cleaned, status = DataCleaner.clean(payload)
        
        if cleaned:
            # Add to writer buffer
            writer.add(cleaned)
            print(f"[CLEAN] {cleaned['sensor_id']} - Temp: {cleaned['temperature']}C, "
                  f"Humidity: {cleaned['humidity']}%, Light: {cleaned['light_intensity']} Lux")
            
            # Check if should flush
            if writer.should_flush():
                writer.save_to_file()
        else:
            print(f"[REJECT] {payload.get('sensor_id', 'unknown')} - {status}")
            
    except json.JSONDecodeError:
        print(f"[ERROR] Invalid JSON: {msg.payload}")
    except Exception as e:
        print(f"[ERROR] {e}")

def main():
    """Main function to run the cleaner"""
    print("=" * 60)
    print("Smart Agriculture Cleaner - MQTT Subscriber")
    print("=" * 60)
    
    # Create MQTT client
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    
    try:
        # Connect to MQTT broker
        print(f"[MQTT] Connecting to {MQTT_CONFIG['broker']}:{MQTT_CONFIG['port']}...")
        client.connect(MQTT_CONFIG['broker'], MQTT_CONFIG['port'], 60)
        
        print("[START] Cleaning data. Press Ctrl+C to stop.\n")
        print("[INFO] Data will be saved in batches of", BATCH_SIZE)
        print("[INFO] Output directory:", os.path.abspath(LOCAL_OUTPUT_DIR))
        print("-" * 60)
        
        # Start listening
        client.loop_forever()
        
    except KeyboardInterrupt:
        print("\n[STOP] Cleaner stopped by user")
        # Save remaining data
        if writer.buffer:
            writer.save_to_file()
        print(f"[SUMMARY] Total records processed: {writer.get_total_count()}")
    except ConnectionRefusedError:
        print("[ERROR] Cannot connect to MQTT broker. Make sure Mosquitto is running.")
        print("[TIP] Run: mosquitto")
    except Exception as e:
        print(f"[ERROR] {e}")
    finally:
        client.disconnect()

if __name__ == "__main__":
    main()
