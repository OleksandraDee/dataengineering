"""Етап 2. Імітація одного датчика: періодично надсилає температуру та вологість
у топік building_sensors. Для кількох датчиків запустіть скрипт у кількох терміналах."""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

from configs import connection_params, SENSORS_TOPIC

# ID датчика — випадкове, але постійне протягом одного запуску
SENSOR_ID = random.randint(1000, 9999)

producer = KafkaProducer(
    **connection_params,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

print(f"Sensor {SENSOR_ID} started. Sending data to '{SENSORS_TOPIC}' (Ctrl+C to stop)")

try:
    i = 0
    while True:
        data = {
            "sensor_id": SENSOR_ID,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "temperature": round(random.uniform(25, 45), 1),
            "humidity": round(random.uniform(15, 85), 1),
        }
        # key = ID датчика -> всі повідомлення одного датчика потрапляють в одну партицію
        producer.send(SENSORS_TOPIC, key=str(SENSOR_ID), value=data)
        producer.flush()
        print(f"[{i}] Sent: {data}")
        i += 1
        time.sleep(2)
except KeyboardInterrupt:
    print(f"\nSensor {SENSOR_ID} stopped.")
finally:
    producer.close()
