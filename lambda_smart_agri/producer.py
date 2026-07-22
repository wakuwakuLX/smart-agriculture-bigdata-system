"""
Smart Agriculture - Producer
Simulate sensor data and send via MQTT
"""

import paho.mqtt.client as mqtt
import json
import time
from datetime import datetime
import random
import sys
import os

# Add parent directory to path for config import
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Import configuration
from config import (
    MQTT_CONFIG,
    VALIDATION_RULES,
    SENSOR_CONFIG
)

# Sensor IDs from config
SENSOR_IDS = SENSOR_CONFIG["ids"]

# Data ranges from config
TEMP_MIN, TEMP_MAX = VALIDATION_RULES["temperature"]["min"], VALIDATION_RULES["temperature"]["max"]
HUMIDITY_MIN, HUMIDITY_MAX = VALIDATION_RULES["humidity"]["min"], VALIDATION_RULES["humidity"]["max"]
LIGHT_MIN, LIGHT_MAX = VALIDATION_RULES["light_intensity"]["min"], VALIDATION_RULES["light_intensity"]["max"]

# Store last values for each sensor for continuity
last_values = {sensor_id: {
    "temperature": round(random.uniform(15, 30), 2),
    "humidity": round(random.uniform(40, 70), 2),
    "light_intensity": round(random.uniform(500, 2000), 2)
} for sensor_id in SENSOR_IDS}

def generate_sensor_data(sensor_id):
    """Generate realistic sensor data with continuity"""
    timestamp = datetime.now().isoformat()
    last = last_values[sensor_id]
    
    temp_change = random.uniform(-2, 2)
    humidity_change = random.uniform(-5, 5)
    light_change = random.uniform(-100, 100)
    
    temperature = round(max(TEMP_MIN, min(TEMP_MAX, last["temperature"] + temp_change)), 2)
    humidity = round(max(HUMIDITY_MIN, min(HUMIDITY_MAX, last["humidity"] + humidity_change)), 2)
    light_intensity = round(max(LIGHT_MIN, min(LIGHT_MAX, last["light_intensity"] + light_change)), 2)
    
    last_values[sensor_id] = {
        "temperature": temperature,
        "humidity": humidity,
        "light_intensity": light_intensity
    }
    
    return {
        "sensor_id": sensor_id,
        "timestamp": timestamp,
        "temperature": temperature,
        "humidity": humidity,
        "light_intensity": light_intensity
    }

def on_connect(client, userdata, flags, rc):
    """Callback when connected to MQTT broker"""
    print(f"[MQTT] Connected with result code {rc}")
    if rc == 0:
        print("[MQTT] Successfully connected to broker")
    else:
        print(f"[MQTT] Connection failed with code {rc}")

def on_publish(client, userdata, mid):
    """Callback when message is published"""
    pass

def main():
    """Main function to run the producer"""
    print("=" * 60)
    print("Smart Agriculture Producer - MQTT Data Publisher")
    print("=" * 60)
    
    # Create MQTT client
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_publish = on_publish
    
    try:
        # Connect to MQTT broker
        print(f"[MQTT] Connecting to {MQTT_CONFIG['broker']}:{MQTT_CONFIG['port']}...")
        client.connect(MQTT_CONFIG['broker'], MQTT_CONFIG['port'], 60)
        client.loop_start()
        
        print(f"[MQTT] Publishing to topic: {MQTT_CONFIG['topic']}")
        print("[START] Press Ctrl+C to stop\n")
        
        # Main loop - generate and publish data
        count = 0
        while True:
            for sensor_id in SENSOR_IDS:
                # Generate data
                data = generate_sensor_data(sensor_id)
                payload = json.dumps(data)
                
                # Publish to MQTT
                client.publish(MQTT_CONFIG['topic'], payload)
                count += 1
                
                print(f"[{count:4d}] {data['sensor_id']} | "
                      f"Temp: {data['temperature']:6.2f}C | "
                      f"Humidity: {data['humidity']:5.2f}% | "
                      f"Light: {data['light_intensity']:7.2f} Lux")
            
            # Wait before next batch
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n[STOP] Producer stopped by user")
    except ConnectionRefusedError:
        print("[ERROR] Cannot connect to MQTT broker. Make sure Mosquitto is running.")
    except Exception as e:
        print(f"[ERROR] {e}")
    finally:
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    main()
