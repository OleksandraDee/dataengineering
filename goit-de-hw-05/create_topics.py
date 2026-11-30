"""Етап 1. Створення трьох топіків у Kafka."""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import (connection_params, MY_NAME, SENSORS_TOPIC,
                     TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC)

admin_client = KafkaAdminClient(**connection_params)

num_partitions = 2
replication_factor = 1

for topic_name in [SENSORS_TOPIC, TEMPERATURE_ALERTS_TOPIC, HUMIDITY_ALERTS_TOPIC]:
    new_topic = NewTopic(name=topic_name,
                         num_partitions=num_partitions,
                         replication_factor=replication_factor)
    try:
        admin_client.create_topics(new_topics=[new_topic], validate_only=False)
        print(f"Topic '{topic_name}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic_name}' already exists.")
    except Exception as e:
        print(f"An error occurred while creating '{topic_name}': {e}")

# Перевірка: виводимо лише свої топіки (скриншот №1)
print("\nMy topics:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
