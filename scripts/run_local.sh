#!/usr/bin/env bash
# 手元で同じ実験を流す（Iceberg なし。Spark 4.1 自身の Parquet 書き込み）
# 前提: Java 17 以上、pip install pyspark==4.1.1 pytest
# 結果: results/local/art11/{layouts,rules}/*.json
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=glue
python3 -m pytest -q tests
python3 glue/art11_rules.py --LOCAL true "$@"
python3 glue/art11_layouts.py --LOCAL true "$@"
python3 tools/art11_report.py results/local
