#!/usr/bin/env bash
# Glue ジョブを流して、終わるまで待ち、結果の JSON を results/aws/ に取ってくる
# 使い方:
#   ./scripts/run.sh rules                      # 実験2（数分）
#   ./scripts/run.sh layouts                    # 実験1（既定 3,000 万行）
#   ./scripts/run.sh layouts --ROWS 1000000     # 引数を足して流す（小さく試すとき）
#   ./scripts/run.sh rules --CATALOG glue_catalog   # Glue Data Catalog（汎用 S3）に書く
set -euo pipefail
PREFIX=${PREFIX:-cb11}
REGION=${AWS_REGION:-ap-northeast-1}
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${PREFIX}-lake-${ACCOUNT}-${REGION}"
JOB="${PREFIX}-$1"; shift
cd "$(dirname "$0")/.."

ARGS="{}"
if [ $# -gt 0 ]; then
  ARGS=$(python3 -c 'import json,sys; a=sys.argv[1:]; print(json.dumps(dict(zip(a[0::2], a[1::2]))))' "$@")
fi
RUN_ID=$(aws glue start-job-run --job-name "$JOB" --arguments "$ARGS" --query JobRunId --output text)
echo "started $JOB $RUN_ID"
while true; do
  STATE=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN_ID" --query JobRun.JobRunState --output text)
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|ERROR|TIMEOUT|STOPPED)
      aws glue get-job-run --job-name "$JOB" --run-id "$RUN_ID" --query JobRun.ErrorMessage --output text
      exit 1 ;;
  esac
  sleep 30
done
echo "succeeded: $JOB"
mkdir -p results/aws
aws s3 sync "s3://${BUCKET}/results/art11/" results/aws/ --exclude "*" --include "*.json"
ls -1 results/aws/*/ | tail -5
