print("\nTest 4 — Skew join experiment")

skew_df = (
    df.withColumn(
        "skew_key",
        F.when(F.rand() < 0.95, F.lit("HOT_KEY"))
         .otherwise(F.concat(F.lit("key_"), (F.rand()*1000).cast("int")))
    )
)

small_df = (
    spark.range(100000000)
         .withColumn("skew_key", F.concat(F.lit("key_"), F.col("id")))
)

start = time.time()

join_df = skew_df.join(small_df, "skew_key", "left")

join_df.count()

join_time = time.time() - start

print("Skew join time:", join_time)

join_df.explain("formatted")