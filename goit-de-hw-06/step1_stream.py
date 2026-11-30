from pyspark.sql import SparkSession

# 1. Створюємо Spark-сесію (як у ДЗ3)
spark = SparkSession.builder.appName("hw06-step1").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 2. readStream замість read — читаємо НЕСКІНЧЕННИЙ потік
#    "rate" генерує 1 рядок на секунду: timestamp + value
stream_df = spark.readStream.format("rate").option("rowsPerSecond", 1).load()

# 3. writeStream — куди виводити потік. "console" = друк у термінал
#    trigger(5 seconds) = обробляти нову порцію кожні 5 секунд
query = (stream_df.writeStream
         .format("console")
         .outputMode("append")
         .trigger(processingTime="5 seconds")
         .start())

# 4. Програма працює, поки не натиснеш Ctrl+C
query.awaitTermination()