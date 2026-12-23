"""
検証ジョブ共通ライブラリ（--extra-py-files で全ジョブに配布）

- Glue では 2 つの Iceberg カタログを設定する
    s3t          : S3 Tables（Glue の Iceberg REST エンドポイント経由）
    glue_catalog : Glue Data Catalog（汎用 S3 バケットの Iceberg）
- 手元（--LOCAL true）では Iceberg を使わず、Spark 自身の Parquet 書き込みで同じ実験を流す
  （Maven から Iceberg の jar を取れない環境でも、データ生成・計測・ファイル解析のコードを確かめるため）
- 手元で --LOCAL_ICEBERG true を付けると、OSS の Iceberg（既定 1.11.0、Glue 6.0 と同じ）を Maven から取り、
  ローカルディスク上の Hadoop カタログ local_ice に Iceberg テーブルを書く（Glue との違いを Iceberg の有無で切り分けるため）
- 結果は Glue では s3://BUCKET/results/<key>/、手元では results/local/<key>/ に JSON で残す
"""
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession

COMMON_ARGS = ["JOB_NAME", "BUCKET", "GLUE_DB", "TABLE_BUCKET_ARN", "S3T_NAMESPACE", "REGION", "ACCOUNT_ID"]


def _parse_argv():
    out, it = {}, iter(sys.argv[1:])
    for k in it:
        if k.startswith("--"):
            out[k[2:]] = next(it, "")
    return out


def wants_local():
    """引数に --LOCAL true があるか（args() より前に既定値を切り替えるため）"""
    return str(_parse_argv().get("LOCAL", "false")).lower() == "true"


def is_local(a):
    return str(a.get("LOCAL", "false")).lower() == "true"


def is_local_iceberg(a):
    return is_local(a) and str(a.get("LOCAL_ICEBERG", "false")).lower() == "true"


ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"


def args(extra=None, defaults=None):
    """Glue のジョブ引数を読む。--LOCAL true のときは手元用に既定値で埋める"""
    raw = _parse_argv()
    names = COMMON_ARGS + list(extra or [])
    if str(raw.get("LOCAL", "false")).lower() == "true":
        out = {n: "local" for n in COMMON_ARGS}
        out.update(defaults or {})
        out.update(raw)
        out["JOB_NAME"] = raw.get("JOB_NAME", "local")
        return out
    from awsglue.utils import getResolvedOptions
    optional = [n for n in (defaults or {}) if f"--{n}" not in sys.argv]
    got = getResolvedOptions(sys.argv, [n for n in names if n not in optional])
    for n in optional:
        got[n] = defaults[n]
    return got


def spark_session(a, app_name, extra_conf=None):
    base_conf = {
        # 計測のぶれを減らすため AQE を止める（実行計画からスキャンの指標を取りやすくする目的もある）
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.shuffle.partitions": a.get("SHUFFLE_PARTITIONS", "64"),
    }
    if is_local(a):
        b = SparkSession.builder.appName(app_name).master(a.get("MASTER", "local[4]"))
        b = b.config("spark.sql.warehouse.dir", os.path.abspath(a.get("WAREHOUSE", "spark-warehouse")))
        if is_local_iceberg(a):
            b = (
                b.config("spark.jars.packages", a.get("ICEBERG_PACKAGE", ICEBERG_PACKAGE))
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.local_ice", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.local_ice.type", "hadoop")
                .config("spark.sql.catalog.local_ice.warehouse",
                        "file://" + os.path.abspath(a.get("ICEBERG_WAREHOUSE", "iceberg-warehouse")))
            )
            # Iceberg のベクトル化読み取りを切り替えて、ReadSchema が変わるかを見るため（既定は true）
            if "ICEBERG_VECTORIZATION" in a:
                b = b.config("spark.sql.iceberg.vectorization.enabled", a["ICEBERG_VECTORIZATION"])
    else:
        bucket, region, account = a["BUCKET"], a["REGION"], a["ACCOUNT_ID"]
        table_bucket = a["TABLE_BUCKET_ARN"].split("/")[-1]
        b = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            # S3 Tables（Glue Iceberg REST エンドポイント経由）
            .config("spark.sql.catalog.s3t", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.s3t.type", "rest")
            .config("spark.sql.catalog.s3t.uri", f"https://glue.{region}.amazonaws.com/iceberg")
            .config("spark.sql.catalog.s3t.warehouse", f"{account}:s3tablescatalog/{table_bucket}")
            .config("spark.sql.catalog.s3t.rest.sigv4-enabled", "true")
            .config("spark.sql.catalog.s3t.rest.signing-name", "glue")
            .config("spark.sql.catalog.s3t.rest.signing-region", region)
            # Glue Data Catalog（汎用 S3）
            .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.glue_catalog.type", "glue")
            .config("spark.sql.catalog.glue_catalog.warehouse", f"s3://{bucket}/warehouse/")
            .config("spark.sql.catalog.glue_catalog.glue.region", region)
            .config("spark.sql.catalog.glue_catalog.glue.id", account)
        )
    for k, v in {**base_conf, **(extra_conf or {})}.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    if is_local(a):
        spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_results(a, key, payload):
    """結果を JSON で残す（記事の表はここから作る。数字を手で書き写さない）"""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    body = json.dumps({"job": a.get("JOB_NAME"), "at": ts, "args": {k: v for k, v in a.items() if k not in ("ACCOUNT_ID",)},
                       "results": payload}, ensure_ascii=False, indent=2, default=str)
    if is_local(a):
        d = os.path.join(a.get("RESULTS_DIR", "results/local-iceberg" if is_local_iceberg(a) else "results/local"), key)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{ts}.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(body)
        print(f"results -> {path}")
        return path
    import boto3
    boto3.client("s3", region_name=a["REGION"]).put_object(
        Bucket=a["BUCKET"], Key=f"results/{key}/{ts}.json", Body=body.encode("utf-8"))
    print(body)
    return f"s3://{a['BUCKET']}/results/{key}/{ts}.json"
