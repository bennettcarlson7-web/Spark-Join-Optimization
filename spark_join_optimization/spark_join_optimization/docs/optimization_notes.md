# Spark Join Optimization Notes

## Goal

This project shows how to optimize large Spark joins and partition-heavy workloads using PySpark DataFrames.

## Techniques Demonstrated

### 1. Baseline join

A direct join between orders, customers, and products. This is easy to write but may create large shuffles.

### 2. Broadcast join

Broadcast joins are useful when joining a large fact table to small dimension tables.

```python
orders.join(broadcast(customers), "customer_id")
```

Spark sends the small table to every executor. This avoids a full shuffle on the large table.

### 3. Repartition before join

Repartitioning by the join key can help when two large datasets are joined repeatedly on the same key.

```python
orders.repartition(8, "customer_id")
```

This can reduce skew and make join work more evenly distributed, but repartition itself causes a shuffle.

### 4. Coalesce after filtering or aggregation

Coalesce reduces partitions without a full shuffle. It is useful before writing small outputs.

```python
daily_sales.coalesce(1).write.csv(...)
```

Use it after data volume is smaller, not before heavy joins.

### 5. Cache transformed data

Caching is useful when the same DataFrame is reused by multiple downstream computations.

```python
optimized_sales = broadcast_joined.cache()
optimized_sales.count()
```

The first action materializes the cache. Later aggregations reuse cached data.

## How to analyze behavior

The script saves execution plans to:

```text
output/execution_plans/
```

Look for:

- `BroadcastHashJoin` for broadcast joins
- `SortMergeJoin` for shuffle-based joins
- `Exchange` nodes, which indicate shuffle boundaries
- `InMemoryTableScan`, which indicates cached data usage
- Number of output files in CSV and Parquet folders

## Practical rule of thumb

| Situation | Recommended technique |
|---|---|
| Large fact + small dimension | Broadcast dimension |
| Large + large join on stable key | Repartition by join key |
| Small final output | Coalesce before write |
| Same transformed data reused many times | Cache after transformation |
| Unknown workload size | Start with AQE enabled |
