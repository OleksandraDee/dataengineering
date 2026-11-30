from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import connection_params, MY_NAME, SENSORS_TOPIC, ALERTS_TOPIC

admin_client = KafkaAdminClient(**connection_params)

for topic_name in [SENSORS_TOPIC, ALERTS_TOPIC]:
    try:
        admin_client.create_topics([NewTopic(name=topic_name, num_partitions=2, replication_factor=1)])
        print(f"Topic '{topic_name}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic_name}' already exists.")

print("\nMy topics:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()