#!/usr/bin/env bash
# この記事の Glue スクリプトを、この記事のバケットに置く（L1 縛りなので BucketDeployment は使わない）
# 使い方: ./scripts/upload_assets.sh    （cdk deploy の後。スクリプトを直したら毎回）
set -euo pipefail
PREFIX=${PREFIX:-cb11}
REGION=${AWS_REGION:-ap-northeast-1}
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${PREFIX}-lake-${ACCOUNT}-${REGION}"
cd "$(dirname "$0")/.."
aws s3 sync glue/ "s3://${BUCKET}/scripts/" --exclude "*" --include "*.py" --delete
echo "uploaded to s3://${BUCKET}/scripts/"
