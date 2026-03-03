from pyspark.sql import SparkSession
import time

spark = SparkSession.builder.getOrCreate()

df = spark.table('benchmark_data')

print("Testing repartition...")

start = time.time()
df_repart = df.repartition(200)
df_repart.count()
repart_time = time.time() - start

print("Repartition time:", repart_time)

print("\nRepartition Physical Plan:")
df_repart.explain("formatted")


print("\nTesting coalesce...")

start = time.time()
df_coal = df.coalesce(200)
df_coal.count()
coal_time = time.time() - start

print("Coalesce time:", coal_time)

print("\nCoalesce Physical Plan:")
df_coal.explain("formatted")