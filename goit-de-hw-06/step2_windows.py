from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, avg, window, round as _round

spark = (SparkSession.builder
         .appName("hw06-step2")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "2")   # швидше на ноутбуці
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. "Фейкові датчики" замість Kafka (тимчасово):
#    rate дає timestamp + value, а ми додаємо id, температуру й вологість
sensors_df = (spark.readStream.format("rate").option("rowsPerSecond", 2).load()
              .withColumn("id", col("value") % 3 + 1)                    # 3 датчики: 1, 2, 3
              .withColumn("temperature", _round(25 + rand() * 20, 1))    # 25..45
              .withColumn("humidity", _round(15 + rand() * 70, 1))       # 15..85
              .select("id", "timestamp", "temperature", "humidity"))

# 2. Ковзне вікно 1 хв з кроком 30 с, watermark 10 с -> середні значення
avg_df = (sensors_df
          .withWatermark("timestamp", "10 seconds")
          .groupBy(window(col("timestamp"), "1 minute", "30 seconds"))
          .agg(_round(avg("temperature"), 2).alias("t_avg"),
               _round(avg("humidity"), 2).alias("h_avg")))

# 3. Виводимо в консоль кожні 10 секунд
query = (avg_df.writeStream
         .format("console")
         .outputMode("update")
         .option("truncate", False)
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()