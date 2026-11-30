"""Етапи 3-4. Читає дані з building_sensors, фільтрує їх за пороговими значеннями
і відправляє сповіщення в temperature_alerts та humidity_alerts."""
import json

from kafka import KafkaConsumer, KafkaProducer

from configs import (connection_params, MY_NAME, SENSORS_TOPIC,
                     TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC,
                     TEMPERATURE_MAX, HUMIDITY_MAX, HUMIDITY_MIN)

consumer = KafkaConsumer(
    **connection_params,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=f'{MY_NAME}_alert_processor',
)

producer = KafkaProducer(
    **connection_params,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

consumer.subscribe([SENSORS_TOPIC])
print(f"Subscribed to '{SENSORS_TOPIC}'. Processing data (Ctrl+C to stop)")

try:
    for message in consumer:
        data = message.value
        sensor_id = data["sensor_id"]
        temperature = data["temperature"]
        humidity = data["humidity"]
        print(f"Received: {data}")

        # Перевірка температури
        if temperature > TEMPERATURE_MAX:
            alert = {
                "sensor_id": sensor_id,
                "timestamp": data["timestamp"],
                "temperature": temperature,
                "humidity": humidity,
                "message": f"Temperature {temperature}°C exceeds threshold {TEMPERATURE_MAX}°C",
            }
            producer.send(TEMPERATURE_ALERTS_TOPIC, key=str(sensor_id), value=alert)
            print(f"   -> ALERT sent to '{TEMPERATURE_ALERTS_TOPIC}': {alert['message']}")

        # Перевірка вологості
        if humidity > HUMIDITY_MAX or humidity < HUMIDITY_MIN:
            reason = (f"above {HUMIDITY_MAX}%" if humidity > HUMIDITY_MAX
                      else f"below {HUMIDITY_MIN}%")
            alert = {
                "sensor_id": sensor_id,
                "timestamp": data["timestamp"],
                "temperature": temperature,
                "humidity": humidity,
                "message": f"Humidity {humidity}% is {reason}",
            }
            producer.send(HUMIDITY_ALERTS_TOPIC, key=str(sensor_id), value=alert)
            print(f"   -> ALERT sent to '{HUMIDITY_ALERTS_TOPIC}': {alert['message']}")

        producer.flush()
except KeyboardInterrupt:
    print("\nProcessor stopped.")
finally:
    consumer.close()
    producer.close()
