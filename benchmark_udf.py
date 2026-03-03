from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import DoubleType
import time

spark = SparkSession.builder.getOrCreate()

df = spark.table('benchmark_data').limit(100000)

def add_tax(x):
    return x * 1.18

add_tax_udf = udf(add_tax, DoubleType())

# Native expression
start = time.time()

df_native = df.withColumn("taxed", col("amount") * 1.18)
df_native.collect()

native_time = time.time() - start
print("Native expression time:", native_time)

# Python UDF
start = time.time()

df_udf = df.withColumn("taxed", add_tax_udf(col("amount")))
df_udf.collect()

udf_time = time.time() - start
print("Python UDF time:", udf_time)

print("\nUDF Physical Plan:")
df_udf.explain("formatted")