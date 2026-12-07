# goit-de-hw-05 — Apache Kafka: моніторинг IoT-датчиків

Домашнє завдання до теми 5 курсу **Data Engineering** (Neoversity, AI & ML).

Датчики надсилають температуру й вологість у Kafka-топік, обробник фільтрує дані за пороговими значеннями й пересилає сповіщення в окремі топіки, а споживач виводить сповіщення на екран.

> **Kafka.** Кластер курсу (`77.81.230.104:9092`) був недоступний, тому використано локальну **Kafka 3.9.1 у режимі KRaft** (без Zookeeper і без Docker). Перемикач `USE_LOCAL_KAFKA` у `configs.py` дозволяє працювати з обома варіантами.

## Архітектура

```
sensor_producer.py ×N  →  building_sensors  →  alert_processor.py
                                                 ├─ t > 40°C            →  temperature_alerts ─┐
                                                 └─ h > 80% або h < 20% →  humidity_alerts ────┴→  alerts_consumer.py
```

## Структура

| Файл | Етап | Призначення |
|---|---|---|
| `configs.py` | — | підключення до Kafka, імена топіків, пороги |
| `create_topics.py` | 1 | створення 3 топіків з ідентифікатором `oleksandra_d` |
| `sensor_producer.py` | 2 | один запуск = один датчик із постійним випадковим ID; кожні 2 с t (25–45) і h (15–85) |
| `alert_processor.py` | 3–4 | читає `building_sensors`, фільтрує, надсилає сповіщення в `temperature_alerts` / `humidity_alerts` |
| `alerts_consumer.py` | 5 | читає обидва топіки сповіщень і виводить їх |
| `screenshots/` | | скриншоти виконання |
| `ДЗ5_Дембіцька_Олександра.docx` | | звіт |

## Як запустити

```powershell
pip install kafka-python

# Kafka локально (KRaft), у папці kafka:
$env:KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
.\bin\windows\kafka-server-start.bat config\kraft\server.properties

# у папці goit-de-hw-05, кожен у своєму терміналі:
python create_topics.py
python sensor_producer.py      # 2+ терміналів = 2+ датчиків
python alert_processor.py
python alerts_consumer.py
```

## Результати

- Створено топіки `oleksandra_d_building_sensors`, `oleksandra_d_temperature_alerts`, `oleksandra_d_humidity_alerts`.
- Два датчики (1671 і 9426) одночасно надсилали дані.
- Фільтр коректно обробляє межові значення: t = 40.2°C та h = 19.2% дають сповіщення, h = 79.5% та h = 20.2% — ні; вимір t = 40.7°C, h = 81.7% дає два сповіщення.
- `alerts_consumer.py` отримує сповіщення від обох датчиків з обох топіків.

Скриншоти та пояснення — у звіті `ДЗ5_Дембіцька_Олександра.docx`.
