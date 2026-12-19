#!/usr/bin/env bash
# 記事11のリソースをすべて消す（他の記事には影響しない）
# L1 の CfnBucket は中身があると消せないので、先に空にしてから destroy する。
set -euo pipefail
PREFIX=${PREFIX:-cb11}
REGION=${AWS_REGION:-ap-northeast-1}
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${PREFIX}-lake-${ACCOUNT}-${REGION}"
cd "$(dirname "$0")/.."

# S3 Tables: Spark が作ったテーブルがあると namespace / テーブルバケットを消せないので先に消す
TABLE_BUCKET_ARN="arn:aws:s3tables:${REGION}:${ACCOUNT}:bucket/${PREFIX}-tables"
for t in $(aws s3tables list-tables --table-bucket-arn "$TABLE_BUCKET_ARN" --namespace "${PREFIX}_ns" --query "tables[].name" --output text 2>/dev/null); do
  aws s3tables delete-table --table-bucket-arn "$TABLE_BUCKET_ARN" --namespace "${PREFIX}_ns" --name "$t" || true
done

# Spark が作った（CFN 管理外の）Glue テーブルを削除
for t in $(aws glue get-tables --database-name "${PREFIX}_db" --query "TableList[].Name" --output text 2>/dev/null); do
  aws glue delete-table --database-name "${PREFIX}_db" --name "$t" || true
done

# バケットを空にする（results/ も消えるので、必要なら先に ./scripts/run.sh の取得分を残しておく）
aws s3 rm "s3://${BUCKET}" --recursive --quiet || true

(cd cdk && npx cdk destroy --force)
echo "done: Cb11-IcebergV3Variant"
