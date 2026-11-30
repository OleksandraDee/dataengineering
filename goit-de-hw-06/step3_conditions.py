import os
from pyspark.sql import SparkSession

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

spark = (SparkSession.builder
         .appName("hw06-step3")
         .master("local[*]")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Звичайне (не стрімінгове) читання CSV — як у ДЗ3
conditions_df = spark.read.csv(
    os.path.join(BASE_DIR, "alerts_conditions.csv"),
    header=True,
    inferSchema=True,
)

conditions_df.show(truncate=False)
conditions_df.printSchema()

spark.stop()