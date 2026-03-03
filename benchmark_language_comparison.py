from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

spark = SparkSession.builder.getOrCreate()

df = spark.table('benchmark_data')

print("Running DataFrame API benchmark...")

start = time.time()

df_api = (
    df.groupBy("category")
      .agg(F.sum("amount").alias("total_amount"))
)

df_api.collect()

df_api_time = time.time() - start
print("DataFrame API time:", df_api_time)

print("\nDataFrame Physical Plan:")
df_api.explain("formatted")

df.createOrReplaceTempView("events")

print("\nRunning Spark SQL benchmark...")

start = time.time()

df_sql = spark.sql("""
    SELECT category, SUM(amount) as total_amount
    FROM events
    GROUP BY category
""")

df_sql.collect()

sql_time = time.time() - start
print("Spark SQL time:", sql_time)

print("\nSpark SQL Physical Plan:")
df_sql.explain("formatted")