# True  -> локальна Kafka в Docker (localhost:9092)
# False -> кластер курсу
USE_LOCAL_KAFKA = True

kafka_config = {
    "bootstrap_servers": ['77.81.230.104:9092'],
    "username": 'admin',
    "password": 'VawEzo1ikLtrA8Ug8THa',
    "security_protocol": 'SASL_PLAINTEXT',
    "sasl_mechanism": 'PLAIN'
}

MY_NAME = "oleksandra_d"
SENSORS_TOPIC = f"{MY_NAME}_building_sensors"
ALERTS_TOPIC = f"{MY_NAME}_alerts"

# для kafka-python (producer / consumer / admin)
if USE_LOCAL_KAFKA:
    connection_params = dict(bootstrap_servers=['localhost:9092'])
else:
    connection_params = dict(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
    )

# для Spark (readStream / writeStream з Kafka)
if USE_LOCAL_KAFKA:
    spark_kafka_options = {"kafka.bootstrap.servers": "localhost:9092"}
else:
    spark_kafka_options = {
        "kafka.bootstrap.servers": ",".join(kafka_config['bootstrap_servers']),
        "kafka.security.protocol": kafka_config['security_protocol'],
        "kafka.sasl.mechanism": kafka_config['sasl_mechanism'],
        "kafka.sasl.jaas.config": (
            'org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="{kafka_config["username"]}" password="{kafka_config["password"]}";'
        ),
    }