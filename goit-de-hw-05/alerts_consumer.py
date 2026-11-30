"""Етап 5. Читає сповіщення з temperature_alerts та humidity_alerts і виводить їх на екран."""
import json

from kafka import KafkaConsumer

from configs import (connection_params, MY_NAME,
                     TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC)

consumer = KafkaConsumer(
    **connection_params,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=f'{MY_NAME}_alerts_reader',
)

consumer.subscribe([TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC])
print(f"Subscribed to '{TEMPERATURE_ALERTS_TOPIC}' and '{HUMIDITY_ALERTS_TOPIC}' (Ctrl+C to stop)")

try:
    for message in consumer:
        alert = message.value
        label = "TEMPERATURE" if message.topic == TEMPERATURE_ALERTS_TOPIC else "HUMIDITY"
        print(f"[{label} ALERT] sensor {alert['sensor_id']} at {alert['timestamp']}: "
              f"{alert['message']} (t={alert['temperature']}°C, h={alert['humidity']}%)")
except KeyboardInterrupt:
    print("\nAlerts consumer stopped.")
finally:
    consumer.close()
