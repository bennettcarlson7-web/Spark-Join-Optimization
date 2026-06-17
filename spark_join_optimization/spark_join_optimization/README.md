# Spark Join Optimization

Optimize large joins and partition-heavy workloads using PySpark.

## Architecture

```text
Synthetic ecommerce datasets
        │
        ├── orders: large fact-like dataset
        ├── customers: dimension dataset
        └── products: dimension dataset
        │
        ▼
PySpark DataFrame joins
        ├── baseline join
        ├── broadcast join
        └── repartitioned join
        │
        ▼
Cached transformed sales DataFrame
        │
        ▼
Aggregated analytics tables
        ├── daily_sales
        ├── category_sales
        ├── region_sales
        └── customer_sales
        │
        ▼
CSV, Parquet, execution plans, metrics
```

## Project structure

```text
spark_join_optimization/
├── src/
│   ├── __init__.py
│   └── join_optimization.py
├── docs/
│   └── optimization_notes.md
├── tests/
│   └── test_static_project.py
├── output/
├── data/
├── requirements.txt
├── pyproject.toml
└── run_pipeline.sh
```

## Step 1: Create multiple datasets

The script creates three Spark DataFrames:

- `orders` — large fact-like table
- `customers` — customer dimension
- `products` — product dimension

You can control the dataset size:

```bash
python -m src.join_optimization --customers 10000 --orders 100000 --products 1000
```

## Step 2: Perform joins

The project compares:

- Baseline join
- Broadcast join
- Repartitioned join

## Step 3: Compare repartition vs coalesce

The project uses:

```python
repartition(partitions, "customer_id")
```

before large joins.

It uses:

```python
coalesce(1)
```

after aggregations when writing compact CSV outputs.

## Step 4: Cache transformed data

The optimized joined DataFrame is cached before building multiple marts:

```python
optimized_sales = broadcast_df.cache()
optimized_sales.count()
```

## Step 5: Analyze execution behavior

Execution plans are saved to:

```text
output/execution_plans/
```

Runtime metrics are saved to:

```text
output/run_summary.json
```

## Setup

Install Java 8, 11, or 17. Then run:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

On Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## Run

```bash
python -m src.join_optimization --output output
```

Or:

```bash
chmod +x run_pipeline.sh
./run_pipeline.sh
```

## Smaller local run

If your laptop is slow, run:

```bash
python -m src.join_optimization \
  --output output \
  --customers 1000 \
  --orders 10000 \
  --products 200 \
  --partitions 4
```

## Outputs

```text
output/
├── csv/
│   ├── daily_sales/
│   ├── category_sales/
│   ├── region_sales/
│   └── customer_sales/
├── parquet/
│   ├── daily_sales/
│   ├── category_sales/
│   ├── region_sales/
│   └── customer_sales/
├── execution_plans/
│   ├── baseline_join.txt
│   ├── broadcast_join.txt
│   └── repartition_join.txt
└── run_summary.json
```

## Expected behavior

The exact timings depend on your machine, but generally:

- Broadcast joins should be faster when dimensions are small.
- Repartitioning may help large-to-large joins but can be slower for small data because repartition causes a shuffle.
- Coalesce is best near the end of the pipeline when data is already reduced.
- Cache is useful only when the same transformed DataFrame is reused by multiple actions.

## Run tests

```bash
pytest -q
```

The included tests validate project files and source-code patterns. If PySpark is installed, you can also run the pipeline directly.
