#!/usr/bin/env bash
set -euo pipefail

python -m src.join_optimization \
  --output output \
  --customers 10000 \
  --orders 100000 \
  --products 1000 \
  --partitions 8
