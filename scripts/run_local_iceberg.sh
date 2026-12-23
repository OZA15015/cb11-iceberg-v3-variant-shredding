#!/usr/bin/env bash
# 手元（EC2 など）で、OSS の Spark 4.1.1 + Iceberg 1.11.0（Glue 6.0 と同じバージョン）で実験1を流す
# 前提: Java 17 以上、Python 3.10 以上、pip install pyspark==4.1.1 pytest pyarrow、Maven Central に出られること
# Python を指定するとき: PYTHON=python3.11 ./scripts/run_local_iceberg.sh
# 結果: results/local-iceberg/art11/layouts/*.json
# 例: ./scripts/run_local_iceberg.sh                                 # 通常
#     ./scripts/run_local_iceberg.sh --ICEBERG_VECTORIZATION false    # ベクトル化読み取りを止めて比べる
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=glue
PY="${PYTHON:-python3}"
export PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY"
"$PY" -m pytest -q tests
rm -rf iceberg-warehouse
"$PY" glue/art11_layouts.py --LOCAL true --LOCAL_ICEBERG true --ROWS 2000000 --PARTITIONS 8 \
  --TABLES e1_string,e1_struct,e1_variant,e1_variant_shred,e1_variant_default "$@"
"$PY" tools/art11_report.py results/local-iceberg
