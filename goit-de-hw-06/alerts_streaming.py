import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, from_json, to_json, struct, to_timestamp, avg, window,
                                   current_timestamp, round as _round)
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

from configs import SENSORS_TOPIC, ALERTS_TOPIC, spark_kafka_options

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

spark = (SparkSession.builder
         .appName("hw06-alerts")
         .master("local[*]")
         .config("spark.jars.packages", KAFKA_PACKAGE)
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Читаємо потік з Kafka (замість rate)
raw_df = (spark.readStream
          .format("kafka")
          .options(**spark_kafka_options)
          .option("subscribe", SENSORS_TOPIC)
          .option("startingOffsets", "latest")
          .load())

sensor_schema = StructType([
    StructField("id", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
])

sensors_df = (raw_df
              .select(from_json(col("value").cast("string"), sensor_schema).alias("data"))
              .select("data.*")
              .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")))

# 2. Вікно (як у кроці 2)
avg_df = (sensors_df
          .withWatermark("timestamp", "10 seconds")
          .groupBy(window(col("timestamp"), "1 minute", "30 seconds"))
          .agg(_round(avg("temperature"), 2).alias("t_avg"),
               _round(avg("humidity"), 2).alias("h_avg")))

# 3. Умови (як у кроці 3)
conditions_df = spark.read.csv(os.path.join(BASE_DIR, "alerts_conditions.csv"),
                               header=True, inferSchema=True)

# 4. Cross join + фільтр (як у кроці 4)
humidity_ok = (
    ((col("humidity_min") == -999) | (col("h_avg") >= col("humidity_min"))) &
    ((col("humidity_max") == -999) | (col("h_avg") <= col("humidity_max")))
)
temperature_ok = (
    ((col("temperature_min") == -999) | (col("t_avg") >= col("temperature_min"))) &
    ((col("temperature_max") == -999) | (col("t_avg") <= col("temperature_max")))
)

alerts_df = (avg_df.crossJoin(conditions_df)
             .where(humidity_ok & temperature_ok)
             .select("window", "t_avg", "h_avg",
                     col("code").cast("string").alias("code"), "message")
             .withColumn("timestamp", current_timestamp()))

# 5a. Консоль (для скриншота)
console_query = (alerts_df.writeStream
                 .format("console")
                 .outputMode("update")
                 .option("truncate", False)
                 .trigger(processingTime="10 seconds")
                 .option("checkpointLocation", os.path.join(BASE_DIR, "checkpoints", "console"))
                 .start())

# 5b. Запис алертів у Kafka (JSON)
kafka_query = (alerts_df
               .select(col("code").alias("key"),
                       to_json(struct("window", "t_avg", "h_avg", "code", "message", "timestamp")).alias("value"))
               .writeStream
               .format("kafka")
               .options(**spark_kafka_options)
               .option("topic", ALERTS_TOPIC)
               .outputMode("update")
               .trigger(processingTime="10 seconds")
               .option("checkpointLocation", os.path.join(BASE_DIR, "checkpoints", "kafka"))
               .start())

spark.streams.awaitAnyTermination()
