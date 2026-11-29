import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, round as _round

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

spark = SparkSession.builder.appName("goit-de-hw-03").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")  # менше шуму в консолі


# ---------- 1. Завантаження даних ----------
# header=True      -> перший рядок CSV — це назви колонок
# inferSchema=True -> Spark сам визначає типи (age, price, quantity стануть числами)
users_df = spark.read.csv(os.path.join(DATA_DIR, "users.csv"), header=True, inferSchema=True)
purchases_df = spark.read.csv(os.path.join(DATA_DIR, "purchases.csv"), header=True, inferSchema=True)
products_df = spark.read.csv(os.path.join(DATA_DIR, "products.csv"), header=True, inferSchema=True)

print("=== 1. Users ===")
users_df.show(5)
users_df.printSchema()

print("=== 1. Purchases ===")
purchases_df.show(5)
purchases_df.printSchema()

print("=== 1. Products ===")
products_df.show(5)
products_df.printSchema()


# ---------- 2. Очищення: видаляємо рядки з пропущеними значеннями ----------
print("=== 2. Кількість рядків до / після dropna() ===")
print("users:     ", users_df.count(), "->", end=" ")
users_df = users_df.dropna()
print(users_df.count())

print("purchases: ", purchases_df.count(), "->", end=" ")
purchases_df = purchases_df.dropna()
print(purchases_df.count())

print("products:  ", products_df.count(), "->", end=" ")
products_df = products_df.dropna()
print(products_df.count())


# ---------- Підготовка: одна "широка" таблиця покупок ----------
# purchases + products (ціна, категорія) + users (вік)
# Сума покупки = quantity * price
purchases_full_df = (
    purchases_df
    .join(products_df, on="product_id", how="inner")
    .join(users_df, on="user_id", how="inner")
    .withColumn("total_amount", col("quantity") * col("price"))
)


# ---------- 3. Загальна сума покупок за кожною категорією ----------
print("=== 3. Загальна сума покупок за категоріями ===")
category_total_df = (
    purchases_full_df
    .groupBy("category")
    .agg(_round(_sum("total_amount"), 2).alias("total_amount"))
    .orderBy(col("total_amount").desc())
)
category_total_df.show()


# ---------- 4. Сума покупок за категоріями для віку 18–25 включно ----------
print("=== 4. Сума покупок за категоріями (вік 18–25) ===")
# between() включає обидві межі: 18 <= age <= 25
purchases_18_25_df = purchases_full_df.where(col("age").between(18, 25))

category_18_25_df = (
    purchases_18_25_df
    .groupBy("category")
    .agg(_sum("total_amount").alias("total_amount"))
)
# округлюємо лише для показу; для етапу 5 рахуємо з точних (неокруглених) сум
category_18_25_df \
    .withColumn("total_amount", _round(col("total_amount"), 2)) \
    .orderBy(col("total_amount").desc()) \
    .show()


# ---------- 5. Частка кожної категорії від сумарних витрат групи 18–25 ----------
print("=== 5. Частка витрат за категоріями (вік 18–25), % ===")
# Загальна сума витрат групи 18–25 — одне число (action collect() повертає його в Python)
total_18_25 = purchases_18_25_df.agg(_sum("total_amount")).collect()[0][0]
print("Загальні витрати групи 18–25:", round(total_18_25, 2))

category_share_df = (
    category_18_25_df
    .withColumn("percentage", _round(col("total_amount") / total_18_25 * 100, 2))
    .withColumn("total_amount", _round(col("total_amount"), 2))
    .orderBy(col("percentage").desc())
)
category_share_df.show()


# ---------- 6. Топ-3 категорії за відсотком витрат (вік 18–25) ----------
print("=== 6. Топ-3 категорії за відсотком витрат (вік 18–25) ===")
top3_df = category_share_df.orderBy(col("percentage").desc()).limit(3)
top3_df.show()


spark.stop()