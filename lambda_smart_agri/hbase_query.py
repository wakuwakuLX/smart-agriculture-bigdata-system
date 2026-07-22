"""
Smart Agriculture - HBase Query Examples
Real-time query examples from HBase
"""

import happybase
import sys
from datetime import datetime
import os

# Add parent directory to path for config import
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Import configuration
from config import (
    HBASE_CONFIG
)

# Table names from config
TABLE_REALTIME = "sensor_realtime"
TABLE_STATS = "sensor_stats"
TABLE_ALERTS = "sensor_alerts"

class HBaseQuery:
    """HBase query operations for sensor data"""
    
    def __init__(self):
        """Initialize connection to HBase"""
        try:
            host = HBASE_CONFIG['host']
            port = HBASE_CONFIG['port']
            self.connection = happybase.Connection(host, port=port)
            self.connection.open()
            print(f"[HBASE] Connected to HBase at {host}:{port}")
            print(f"[HBASE] Tables: {self.connection.tables()}")
        except Exception as e:
            print(f"[ERROR] Cannot connect to HBase: {e}")
            sys.exit(1)
    
    def get_table(self, table_name):
        """Get table object"""
        return self.connection.table(table_name)
    
    def query_latest_sensor_data(self, sensor_id):
        """Query latest data for a specific sensor"""
        print(f"\n{'='*60}")
        print(f"Query: Latest data for sensor {sensor_id}")
        print('='*60)
        
        table = self.get_table(TABLE_REALTIME)
        prefix = f"{sensor_id}_".encode()
        
        rows = []
        for key, data in table.scan(row_prefix=prefix, reverse=True, limit=5):
            rows.append({
                'rowkey': key.decode(),
                'sensor_id': data[b'cf:sensor_id'].decode(),
                'timestamp': data[b'cf:event_time'].decode(),
                'temperature': float(data[b'cf:temperature']),
                'humidity': float(data[b'cf:humidity']),
                'light_intensity': float(data[b'cf:light_intensity'])
            })
        
        if rows:
            print(f"Found {len(rows)} records:")
            for row in rows:
                print(f"\n  Rowkey: {row['rowkey']}")
                print(f"  Time: {row['timestamp']}")
                print(f"  Temperature: {row['temperature']}°C")
                print(f"  Humidity: {row['humidity']}%")
                print(f"  Light: {row['light_intensity']} Lux")
        else:
            print(f"No data found for sensor {sensor_id}")
        
        return rows
    
    def query_sensor_by_time_range(self, sensor_id, start_time, end_time):
        """Query sensor data within time range"""
        print(f"\n{'='*60}")
        print(f"Query: {sensor_id} from {start_time} to {end_time}")
        print('='*60)
        
        table = self.get_table(TABLE_REALTIME)
        start_key = f"{sensor_id}_{start_time}".encode()
        end_key = f"{sensor_id}_{end_time}".encode()
        
        rows = []
        for key, data in table.scan(row_start=start_key, row_stop=end_key):
            rows.append({
                'rowkey': key.decode(),
                'sensor_id': data[b'cf:sensor_id'].decode(),
                'timestamp': data[b'cf:event_time'].decode(),
                'temperature': float(data[b'cf:temperature']),
                'humidity': float(data[b'cf:humidity']),
                'light_intensity': float(data[b'cf:light_intensity'])
            })
        
        print(f"Found {len(rows)} records")
        for row in rows[:5]:  # Show first 5
            print(f"  [{row['timestamp']}] Temp: {row['temperature']}°C, "
                  f"Humidity: {row['humidity']}%, Light: {row['light_intensity']} Lux")
        
        return rows
    
    def query_all_sensors_latest(self):
        """Query latest data for all sensors"""
        print(f"\n{'='*60}")
        print("Query: Latest data for all sensors")
        print('='*60)
        
        table = self.get_table(TABLE_REALTIME)
        sensors_data = {}
        
        for key, data in table.scan():
            sensor_id = data[b'cf:sensor_id'].decode()
            timestamp = data[b'cf:event_time'].decode()
            
            if sensor_id not in sensors_data or timestamp > sensors_data[sensor_id]['timestamp']:
                sensors_data[sensor_id] = {
                    'timestamp': timestamp,
                    'temperature': float(data[b'cf:temperature']),
                    'humidity': float(data[b'cf:humidity']),
                    'light_intensity': float(data[b'cf:light_intensity'])
                }
        
        print(f"\nTotal sensors: {len(sensors_data)}")
        for sensor_id, data in sorted(sensors_data.items()):
            status = "ALERT" if data['temperature'] > 35 or data['temperature'] < 5 else "NORMAL"
            print(f"\n[{sensor_id}] {status}")
            print(f"  Time: {data['timestamp']}")
            print(f"  Temperature: {data['temperature']}°C")
            print(f"  Humidity: {data['humidity']}%")
            print(f"  Light: {data['light_intensity']} Lux")
        
        return sensors_data
    
    def query_alerts(self, alert_type=None):
        """Query alerts from HBase"""
        print(f"\n{'='*60}")
        print(f"Query: Alerts {f'({alert_type})' if alert_type else '(all)'}")
        print('='*60)
        
        table = self.get_table(TABLE_ALERTS)
        alerts = []
        
        for key, data in table.scan(reverse=True, limit=50):
            alert = {
                'rowkey': key.decode(),
                'sensor_id': data[b'cf:sensor_id'].decode(),
                'alert_type': data[b'cf:alert_type'].decode(),
                'dt': data[b'cf:dt'].decode(),
                'hour': data[b'cf:hour'].decode(),
                'value': float(data[b'cf:value']),
                'alert_time': data[b'cf:alert_time'].decode()
            }
            
            if alert_type is None or alert['alert_type'] == alert_type:
                alerts.append(alert)
        
        if alerts:
            print(f"Found {len(alerts)} alerts:")
            for alert in alerts[:10]:  # Show first 10
                print(f"\n  [{alert['alert_type']}] {alert['sensor_id']}")
                print(f"    Time: {alert['dt']} {alert['hour']}:00")
                print(f"    Value: {alert['value']}")
                print(f"    Alert Time: {alert['alert_time']}")
        else:
            print("No alerts found")
        
        return alerts
    
    def query_statistics(self, sensor_id, date):
        """Query hourly statistics for a sensor"""
        print(f"\n{'='*60}")
        print(f"Query: Hourly statistics for {sensor_id} on {date}")
        print('='*60)
        
        table = self.get_table(TABLE_STATS)
        prefix = f"{sensor_id}_{date}_".encode()
        
        stats = []
        for key, data in table.scan(row_prefix=prefix):
            stats.append({
                'rowkey': key.decode(),
                'sensor_id': data[b'cf:sensor_id'].decode(),
                'dt': data[b'cf:dt'].decode(),
                'hour': data[b'cf:hour'].decode(),
                'avg_temp': float(data[b'cf:avg_temp']),
                'avg_humidity': float(data[b'cf:avg_humidity']),
                'avg_light': float(data[b'cf:avg_light'])
            })
        
        if stats:
            print(f"Found {len(stats)} hourly statistics:")
            for stat in stats:
                print(f"  [{stat['hour']}:00] Temp: {stat['avg_temp']:.2f}°C, "
                      f"Humidity: {stat['avg_humidity']:.2f}%, Light: {stat['avg_light']:.2f}")
        else:
            print(f"No statistics found for {sensor_id} on {date}")
        
        return stats
    
    def close(self):
        """Close HBase connection"""
        self.connection.close()
        print("\n[HBASE] Connection closed")

def main():
    """Main function to demonstrate HBase queries"""
    print("=" * 60)
    print("Smart Agriculture - HBase Query Examples")
    print("=" * 60)
    
    try:
        # Create HBase query object
        query = HBaseQuery()
        
        # Query 1: Latest data for specific sensor
        query.query_latest_sensor_data("sensor_001")
        
        # Query 2: Latest data for all sensors
        query.query_all_sensors_latest()
        
        # Query 3: Temperature alerts
        query.query_alerts("TEMPERATURE")
        
        # Query 4: Hourly statistics
        query.query_statistics("sensor_001", "2026-05-09")
        
        # Close connection
        query.close()
        
        print("\n" + "=" * 60)
        print("[SUCCESS] All queries completed!")
        print("=" * 60)
        
    except Exception as e:
        print(f"\n[ERROR] {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
