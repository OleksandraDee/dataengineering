import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, avg, window, current_timestamp, round as _round

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

spark = (SparkSession.builder
         .appName("hw06-step5")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Умови алертів (статична таблиця, крок 3)
conditions_df = spark.read.csv(os.path.join(BASE_DIR, "alerts_conditions.csv"),
                               header=True, inferSchema=True)

# 2. Фейкові датчики (тимчасово замість Kafka).
#    ТЕСТОВІ діапазони зсунуті, щоб алерти точно з'явились:
#    температура 30..50 (середнє ~40 -> часто "hot"), вологість 0..60 (середнє ~30 -> "dry")
sensors_df = (spark.readStream.format("rate").option("rowsPerSecond", 2).load()
              .withColumn("id", col("value") % 3 + 1)
              .withColumn("temperature", _round(30 + rand() * 20, 1))
              .withColumn("humidity", _round(rand() * 60, 1))
              .select("id", "timestamp", "temperature", "humidity"))

# 3. Ковзне вікно (крок 2)
avg_df = (sensors_df
          .withWatermark("timestamp", "10 seconds")
          .groupBy(window(col("timestamp"), "1 minute", "30 seconds"))
          .agg(_round(avg("temperature"), 2).alias("t_avg"),
               _round(avg("humidity"), 2).alias("h_avg")))

# 4. Cross join + фільтр (крок 4)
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
             .select("window", "t_avg", "h_avg", "code", "message")
             .withColumn("timestamp", current_timestamp()))

# 5. Поки що виводимо в консоль (на останньому кроці — у Kafka)
query = (alerts_df.writeStream
         .format("console")
         .outputMode("update")
         .option("truncate", False)
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()
