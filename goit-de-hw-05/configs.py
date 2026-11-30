# Налаштування підключення до Kafka-кластера курсу (дані з конспекту теми 5)
kafka_config = {
    "bootstrap_servers": ['77.81.230.104:9092'],
    "username": 'admin',
    "password": 'VawEzo1ikLtrA8Ug8THa',
    "security_protocol": 'SASL_PLAINTEXT',
    "sasl_mechanism": 'PLAIN'
}

# True  -> локальна Kafka в Docker (localhost:9092, без автентифікації)
# False -> кластер курсу (SASL)
USE_LOCAL_KAFKA = True

# Ідентифікатор, який додається до імен топіків, щоб вони не дублювалися з іншими студентами
MY_NAME = "oleksandra_d"

# Імена топіків
SENSORS_TOPIC = f"{MY_NAME}_building_sensors"
TEMPERATURE_ALERTS_TOPIC = f"{MY_NAME}_temperature_alerts"
HUMIDITY_ALERTS_TOPIC = f"{MY_NAME}_humidity_alerts"

# Порогові значення
TEMPERATURE_MAX = 40   # °C
HUMIDITY_MAX = 80      # %
HUMIDITY_MIN = 20      # %

# Параметри підключення, спільні для admin / producer / consumer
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