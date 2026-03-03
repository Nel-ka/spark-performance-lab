from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import time

spark = SparkSession.builder.getOrCreate()
N = 20_000_000  # adjustable 10M–50M

print(f"Generating {N} rows...")

start = time.time()

df = (
    spark.range(0, N)
        .withColumn("user_id", (rand()*100000).cast("int"))
        .withColumn("amount", (rand()*100).cast("double"))
        .withColumn("category", when(rand() > 0.5, "A").otherwise("B"))
        .withColumn("event_date", current_date())
)

df.write.mode("overwrite").format("delta").saveAsTable("benchmark_data")

end = time.time()

print("Data generation time:", end - start)