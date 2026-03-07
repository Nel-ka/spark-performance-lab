# spark-performance-lab

Controlled Spark performance experiments focused on understanding execution plans, shuffle behavior, and Python UDF impact.

Environment:
- Databricks Community Edition (Serverless, Photon enabled)
- Synthetic dataset: 20M rows (Parquet)

---

## Dataset Generation

Synthetic dataset created using `spark.range()` with the following columns:

- `user_id` (int)
- `amount` (double)
- `category` (A / B)
- `event_date` (date)

Stored as Parquet for realistic scan behavior.

---

# Benchmark 1 — DataFrame API vs Spark SQL

### Objective
Determine whether Spark SQL and DataFrame API produce different execution performance for equivalent logic.

### Query
Group by `category` and compute `SUM(amount)`.

### Results

| Approach      | Execution Time|
|---------------|---------------|
| DataFrame API | 0.76s         |
| Spark SQL     | 0.70s         |

### Physical Plan Observations

Both approaches produced **identical physical plans**:

- `AdaptiveSparkPlan`
- Partial `PhotonGroupingAgg`
- `PhotonShuffleExchange` (332 partitions)
- Final `PhotonGroupingAgg`
- Fully supported by Photon engine

### Conclusion

Spark SQL and DataFrame API both compile into the same Catalyst logical plan and identical physical execution plan.

There is **no inherent performance difference** when expressing equivalent logic.

Performance depends on the plan, not the API used.

---

# Benchmark 2 — Native Expression vs Python UDF

### Objective
Measure performance impact of Python UDF compared to native Spark expressions.

### Dataset
100k rows used (full 20M rows caused significant slowdown due to Python execution overhead).

### Query
Add 18% tax to `amount` column.

### Results

| Method           | Execution Time|
|------------------|---------------|
| Native expression| 1.44s         |
| Python UDF       | 4.11s         |

### Physical Plan Differences

**Native Expression**
- Fully supported by Photon
- Vectorized execution
- No Python execution nodes

**Python UDF**
- Introduced `BatchEvalPython`
- Triggered `ColumnarToRow`
- Disabled full Photon optimization
- JVM ↔ Python boundary crossing

### Conclusion

Python UDF breaks the optimized JVM execution pipeline, disables vectorized processing, and introduces serialization overhead.

Avoid Python UDF in performance-critical paths. Prefer built-in Spark functions whenever possible.

---

# Benchmark 3 — Repartition vs Coalesce

### Objective
Understand shuffle behavior differences between `repartition()` and `coalesce()`.

### Dataset
20M rows (Parquet)

### Experiment
Reduce partitions to 200 using:
- `repartition(200)`
- `coalesce(200)`

### Results

| Method       | Execution Time|
|--------------|---------------|
| Repartition  | 2.43s         |
| Coalesce     | 0.56s         |

### Physical Plan Differences

**Repartition**
- Introduced `PhotonShuffleExchangeSink`
- Used `RoundRobinPartitioning`
- Triggered full shuffle
- Wide transformation

**Coalesce**
- No shuffle
- Simple `Coalesce` operator
- Narrow transformation

### Conclusion

`repartition()` triggers full data shuffle and network I/O.

`coalesce()` avoids shuffle when reducing partitions and is significantly cheaper.

Use `repartition()` only when full redistribution is required.  
Use `coalesce()` when reducing partitions without reshuffling data.

---
# Benchmark 4 — Partition Strategy Experiment

### Objective

Evaluate how partition strategy affects Spark aggregation performance.

### Experiments

1. Default aggregation
2. Repartition before aggregation
3. Coalesce before write
4. Artificial skew simulation

### Results

| Experiment | Execution Time |
|-----------|---------------|
| Default aggregation | 0.63s |
| Repartition before aggregation | 2.52s |
| Coalesce before write | 6.78s (includes write) |
| Artificial skew aggregation | ~3.7 seconds |

### Conclusion

Spark’s optimizer already generates efficient aggregation pipelines.  
Manual repartitioning should be used carefully, as it can introduce unnecessary shuffle stages and degrade performance.
Skewed keys can cause uneven partition workloads during shuffle joins.  
In large datasets this often leads to jobs stalling near completion due to a single overloaded task.

# Key Takeaways

1. Spark SQL and DataFrame API produce identical execution plans when logic is equivalent.
2. Python UDF introduces significant performance overhead due to JVM ↔ Python boundary crossing.
3. Shuffle operations are expensive; avoid unnecessary repartitioning.
4. Physical plan inspection (`explain("formatted")`) is essential for understanding performance behavior.
5. Spark's default aggregation plan already performs partial aggregation before shuffle.
6. Manual repartitioning before aggregation introduced an extra shuffle stage and significantly increased runtime.
7. Coalesce avoids shuffle and is efficient when reducing partitions before writing output files.
8. Artificial skew simulation demonstrated how uneven key distribution can affect aggregation workloads.

---

This repository focuses on controlled experiments rather than theoretical explanations.  
All conclusions are based on observed execution plans and runtime behavior.