"""Spark Join Optimization Lab.

This script creates synthetic ecommerce datasets and compares common Spark join and
partition optimization techniques:

1. Baseline large-table join
2. Broadcast join for small dimensions
3. Repartition before joining on a high-cardinality key
4. Coalesce after filtering before writing smaller outputs
5. Cache transformed data reused across multiple aggregations
6. Explain-plan capture for execution-behavior analysis

Run:
    python -m src.join_optimization --output output --customers 10000 --orders 100000
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Dict, Tuple

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.functions import (
        broadcast,
        col,
        count,
        current_timestamp,
        expr,
        lit,
        round as spark_round,
        sum as spark_sum,
        when,
    )
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )
except Exception:  # pragma: no cover - lets static tests import helpers without Spark
    DataFrame = object  # type: ignore
    SparkSession = object  # type: ignore


def create_spark(app_name: str = "spark-join-optimization") -> SparkSession:
    """Create a local Spark session with useful tuning defaults."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
        .getOrCreate()
    )


def create_datasets(
    spark: SparkSession,
    num_customers: int = 10_000,
    num_orders: int = 100_000,
    num_products: int = 1_000,
) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """Create customers, products, and orders DataFrames."""
    customers = (
        spark.range(1, num_customers + 1)
        .withColumnRenamed("id", "customer_id")
        .withColumn("customer_name", expr("concat('customer_', customer_id)"))
        .withColumn(
            "region",
            when(col("customer_id") % 4 == 0, lit("West"))
            .when(col("customer_id") % 4 == 1, lit("East"))
            .when(col("customer_id") % 4 == 2, lit("South"))
            .otherwise(lit("Midwest")),
        )
    )

    products = (
        spark.range(1, num_products + 1)
        .withColumnRenamed("id", "product_id")
        .withColumn("product_name", expr("concat('product_', product_id)"))
        .withColumn(
            "category",
            when(col("product_id") % 5 == 0, lit("Electronics"))
            .when(col("product_id") % 5 == 1, lit("Home"))
            .when(col("product_id") % 5 == 2, lit("Fashion"))
            .when(col("product_id") % 5 == 3, lit("Sports"))
            .otherwise(lit("Books")),
        )
        .withColumn("list_price", spark_round((col("product_id") % 200) + lit(9.99), 2))
    )

    orders = (
        spark.range(1, num_orders + 1)
        .withColumnRenamed("id", "order_id")
        .withColumn("customer_id", ((col("order_id") % num_customers) + 1).cast(IntegerType()))
        .withColumn("product_id", ((col("order_id") % num_products) + 1).cast(IntegerType()))
        .withColumn("quantity", ((col("order_id") % 5) + 1).cast(IntegerType()))
        .withColumn("order_date", expr("date_add(date'2026-05-01', cast(order_id % 30 as int))"))
        .withColumn("created_at", current_timestamp())
    )

    return orders, customers, products


def write_input_snapshots(orders: DataFrame, customers: DataFrame, products: DataFrame, output_dir: Path) -> None:
    """Write sample input snapshots as parquet for inspection."""
    input_dir = output_dir / "input_snapshots"
    orders.limit(1000).write.mode("overwrite").parquet(str(input_dir / "orders_sample"))
    customers.write.mode("overwrite").parquet(str(input_dir / "customers"))
    products.write.mode("overwrite").parquet(str(input_dir / "products"))


def join_baseline(orders: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    """Simple joins without explicit partition or broadcast hints."""
    return (
        orders.join(customers, "customer_id", "inner")
        .join(products, "product_id", "inner")
        .withColumn("sales_amount", spark_round(col("quantity") * col("list_price"), 2))
    )


def join_with_broadcast(orders: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    """Broadcast small dimension tables to reduce shuffle during large fact joins."""
    return (
        orders.join(broadcast(customers), "customer_id", "inner")
        .join(broadcast(products), "product_id", "inner")
        .withColumn("sales_amount", spark_round(col("quantity") * col("list_price"), 2))
    )


def join_with_repartition(orders: DataFrame, customers: DataFrame, products: DataFrame, partitions: int = 8) -> DataFrame:
    """Repartition large datasets by join key before joining."""
    orders_by_customer = orders.repartition(partitions, "customer_id")
    customers_by_customer = customers.repartition(partitions, "customer_id")
    joined = orders_by_customer.join(customers_by_customer, "customer_id", "inner")
    return (
        joined.repartition(partitions, "product_id")
        .join(products.repartition(partitions, "product_id"), "product_id", "inner")
        .withColumn("sales_amount", spark_round(col("quantity") * col("list_price"), 2))
    )


def build_marts(joined: DataFrame) -> Dict[str, DataFrame]:
    """Create analytics tables from joined sales data."""
    daily_sales = (
        joined.groupBy("order_date")
        .agg(
            count("order_id").alias("order_count"),
            spark_sum("quantity").alias("units_sold"),
            spark_round(spark_sum("sales_amount"), 2).alias("revenue"),
        )
        .orderBy("order_date")
    )

    category_sales = (
        joined.groupBy("category")
        .agg(
            count("order_id").alias("order_count"),
            spark_sum("quantity").alias("units_sold"),
            spark_round(spark_sum("sales_amount"), 2).alias("revenue"),
        )
        .orderBy(col("revenue").desc())
    )

    region_sales = (
        joined.groupBy("region")
        .agg(
            count("order_id").alias("order_count"),
            spark_round(spark_sum("sales_amount"), 2).alias("revenue"),
        )
        .orderBy(col("revenue").desc())
    )

    customer_sales = (
        joined.groupBy("customer_id", "customer_name", "region")
        .agg(
            count("order_id").alias("order_count"),
            spark_round(spark_sum("sales_amount"), 2).alias("customer_lifetime_value"),
        )
        .orderBy(col("customer_lifetime_value").desc())
    )

    return {
        "daily_sales": daily_sales,
        "category_sales": category_sales,
        "region_sales": region_sales,
        "customer_sales": customer_sales,
    }


def timed_count(label: str, df: DataFrame) -> Dict[str, float | int | str]:
    """Trigger execution and return elapsed time."""
    start = time.perf_counter()
    row_count = df.count()
    elapsed = round(time.perf_counter() - start, 4)
    return {"strategy": label, "rows": int(row_count), "elapsed_seconds": elapsed}


def save_execution_plan(label: str, df: DataFrame, output_dir: Path) -> None:
    """Save the optimized execution plan to a text file."""
    plan_dir = output_dir / "execution_plans"
    plan_dir.mkdir(parents=True, exist_ok=True)
    plan = df._jdf.queryExecution().toString()  # type: ignore[attr-defined]
    (plan_dir / f"{label}.txt").write_text(plan, encoding="utf-8")


def write_outputs(marts: Dict[str, DataFrame], output_dir: Path) -> None:
    """Write mart tables. Coalesce is used after aggregation to avoid many tiny files."""
    for name, df in marts.items():
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(output_dir / "csv" / name))
        df.write.mode("overwrite").parquet(str(output_dir / "parquet" / name))


def run_pipeline(args: argparse.Namespace) -> Dict[str, object]:
    spark = create_spark()
    spark.sparkContext.setLogLevel(args.log_level)
    output_dir = Path(args.output)
    output_dir.mkdir(parents=True, exist_ok=True)

    orders, customers, products = create_datasets(
        spark,
        num_customers=args.customers,
        num_orders=args.orders,
        num_products=args.products,
    )

    write_input_snapshots(orders, customers, products, output_dir)

    baseline_df = join_baseline(orders, customers, products)
    broadcast_df = join_with_broadcast(orders, customers, products)
    repartition_df = join_with_repartition(orders, customers, products, args.partitions)

    metrics = [
        timed_count("baseline_join", baseline_df),
        timed_count("broadcast_join", broadcast_df),
        timed_count("repartition_join", repartition_df),
    ]

    save_execution_plan("baseline_join", baseline_df, output_dir)
    save_execution_plan("broadcast_join", broadcast_df, output_dir)
    save_execution_plan("repartition_join", repartition_df, output_dir)

    # Cache the chosen transformed dataset because it is reused by multiple marts.
    optimized_sales = broadcast_df.cache()
    cached_count = optimized_sales.count()
    marts = build_marts(optimized_sales)
    write_outputs(marts, output_dir)

    summary = {
        "input_orders": args.orders,
        "customers": args.customers,
        "products": args.products,
        "cached_rows": cached_count,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive_query_execution": spark.conf.get("spark.sql.adaptive.enabled"),
        "metrics": metrics,
        "outputs": sorted(marts.keys()),
    }

    (output_dir / "run_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    spark.stop()
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PySpark join optimization lab")
    parser.add_argument("--output", default="output", help="Output directory")
    parser.add_argument("--customers", type=int, default=10_000, help="Number of customers to generate")
    parser.add_argument("--orders", type=int, default=100_000, help="Number of orders to generate")
    parser.add_argument("--products", type=int, default=1_000, help="Number of products to generate")
    parser.add_argument("--partitions", type=int, default=8, help="Partitions used for repartition join")
    parser.add_argument("--log-level", default="WARN", help="Spark log level")
    return parser.parse_args()


if __name__ == "__main__":
    run_pipeline(parse_args())
