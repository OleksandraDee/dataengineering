import json

from kafka import KafkaConsumer

from configs import connection_params, MY_NAME, ALERTS_TOPIC

consumer = KafkaConsumer(
    **connection_params,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=f'{MY_NAME}_hw06_alerts_reader',
)
consumer.subscribe([ALERTS_TOPIC])
print(f"Subscribed to '{ALERTS_TOPIC}' (Ctrl+C to stop)")

try:
    for message in consumer:
        print(f"Received alert: {message.value}")
except KeyboardInterrupt:
    print("\nReader stopped.")
finally:
    consumer.close()