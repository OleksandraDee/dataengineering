import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, round as _round

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

spark = SparkSession.builder.appName("goit-de-hw-03").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")  # менше шуму в консолі

# ---------- 1. Завантаження даних ----------
# TODO: прочитай users.csv, purchases.csv, products.csv
# підказка: os.path.join(DATA_DIR, "users.csv")

# ---------- 2. Очищення ----------
# TODO: dropna() + count() до і після

spark.stop()