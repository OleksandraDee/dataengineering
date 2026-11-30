import os
import sys

# Spark-worker'и мають використовувати той самий Python, що й основна програма
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

spark = (SparkSession.builder
         .appName("hw06-step4")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Умови алертів з CSV (крок 3)
conditions_df = spark.read.csv(os.path.join(BASE_DIR, "alerts_conditions.csv"),
                               header=True, inferSchema=True)

# 2. ТЕСТОВІ середні значення — ніби це результат вікон з кроку 2
avg_df = spark.createDataFrame(
    [("window A", 35.0, 30.0),   # сухо             -> 101
     ("window B", 42.5, 50.0),   # спекотно         -> 104
     ("window C", 28.0, 90.0),   # холодно і волого -> 103 і 102
     ("window D", 35.0, 50.0)],  # усе в нормі      -> немає алерту
    ["window", "t_avg", "h_avg"],
)
print("=== Середні значення ===")
avg_df.show()

# 3. CROSS JOIN: кожен рядок середніх x кожна умова (4 x 4 = 16 рядків)
joined_df = avg_df.crossJoin(conditions_df)
print("=== Після crossJoin:", joined_df.count(), "рядків ===")
joined_df.select("window", "t_avg", "h_avg", "id", "humidity_min", "humidity_max",
                 "temperature_min", "temperature_max").show(20)

# 4. ФІЛЬТР: значення потрапляє в діапазон умови; -999 = "межу не перевіряємо"
humidity_ok = (
    ((col("humidity_min") == -999) | (col("h_avg") >= col("humidity_min"))) &
    ((col("humidity_max") == -999) | (col("h_avg") <= col("humidity_max")))
)
temperature_ok = (
    ((col("temperature_min") == -999) | (col("t_avg") >= col("temperature_min"))) &
    ((col("temperature_max") == -999) | (col("t_avg") <= col("temperature_max")))
)

alerts_df = (joined_df
             .where(humidity_ok & temperature_ok)
             .select("window", "t_avg", "h_avg", "code", "message"))

print("=== Алерти ===")
alerts_df.show(truncate=False)

spark.stop()