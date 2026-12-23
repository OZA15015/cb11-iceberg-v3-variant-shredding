"""
記事11 実験1: 同じ JSON を 4 通りに持って、読み取りの速さ・サイズ・ファイルの中身を比べる

  e1_string          payload STRING（JSON の文字列のまま）
  e1_struct          payload STRUCT（全キーの和集合のスキーマを先に決める）
  e1_variant         payload VARIANT（write.parquet.shred-variants=false）
  e1_variant_shred   payload VARIANT（write.parquet.shred-variants=true）
  e1_variant_default payload VARIANT（プロパティを付けない → エンジンの既定がわかる）
  e1_variant_sorted  e1_variant_shred と同じだが product_id で並べて書く（ファイルの読み飛ばしを見る）

手元: python glue/art11_layouts.py --LOCAL true --ROWS 300000
手元 + OSS Iceberg: python glue/art11_layouts.py --LOCAL true --LOCAL_ICEBERG true --ROWS 2000000 --PARTITIONS 8
"""
import time

import cblib
import variantlab as vl
from pyspark.sql import functions as F

DEFAULTS = {"ROWS": "30000000", "PARTITIONS": "64", "CATALOG": "s3t", "REPEAT": "3", "INSPECT_FILES": "3", "TABLES": "all"}
LOCAL_DEFAULTS = {"ROWS": "300000", "PARTITIONS": "4", "WAREHOUSE": "spark-warehouse"}
a = cblib.args(list(DEFAULTS), {**DEFAULTS, **(LOCAL_DEFAULTS if cblib.wants_local() else {})})
local = cblib.is_local(a)

spark = cblib.spark_session(a, "art11-layouts")
rows, parts, repeat = int(a["ROWS"]), int(a["PARTITIONS"]), int(a["REPEAT"])

if cblib.is_local_iceberg(a):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local_ice.cb11")
    target = vl.IcebergTarget(spark, "local_ice", "cb11", a)
elif local:
    target = vl.LocalParquetTarget(spark, f"{a['WAREHOUSE']}/art11")
else:
    ns = a["S3T_NAMESPACE"] if a["CATALOG"] == "s3t" else a["GLUE_DB"]
    target = vl.IcebergTarget(spark, a["CATALOG"], ns, a)

src = vl.gen_events(spark, rows, parts)

# (テーブル名, 持ち方, シュレッディング設定, 並べ替え)
PLAN = [
    ("e1_string", "string", None, False),
    ("e1_struct", "struct", None, False),
    ("e1_variant", "variant", False, False),
    ("e1_variant_shred", "variant_shred", True, False),
    ("e1_variant_default", "variant", None, False),
    ("e1_variant_sorted", "variant_shred", True, True),
]
if a["TABLES"] != "all":
    wanted = set(a["TABLES"].split(","))
    PLAN = [p for p in PLAN if p[0] in wanted]

out = {"engine": target.kind, "rows": rows, "partitions": parts, "expected_key_ratio_pct": vl.expected_key_ratio(),
       "spark_version": spark.version, "tables": {}, "queries": []}
if cblib.is_local_iceberg(a):
    out["iceberg_version"] = spark._jvm.org.apache.iceberg.IcebergBuild.version()
    out["iceberg_vectorization"] = spark.conf.get("spark.sql.iceberg.vectorization.enabled", "true(default)")

for name, layout, shred, sort in PLAN:
    df = vl.to_layout(src, layout)
    if sort:
        key = F.get_json_object(F.col("js"), "$.product_id").cast("int")
        df = vl.to_layout(src.withColumn("_k", key).repartitionByRange(parts, "_k").sortWithinPartitions("_k"), layout)
    t0 = time.time()
    info = {"layout": layout, "shred_prop": shred, "sorted_by_product_id": sort}
    try:
        fq = target.write(name, df, vl.payload_type(layout), shred=shred)
        info["write_seconds"] = round(time.time() - t0, 1)
        files = target.files(name)
        info["files"] = len(files)
        info["bytes"] = sum(f[1] for f in files)
        info["properties"] = target.properties(name)
        info["notes"] = getattr(target, "notes", [])
        if layout.startswith("variant") or layout == "struct" or layout == "string":
            info["parquet"] = vl.inspect_parquet(spark, [f[0] for f in files], max_files=int(a["INSPECT_FILES"]))
            info["typed_value_types"] = vl.typed_value_types(info["parquet"])
        info["fqn"] = fq
    except Exception as e:  # 書けなかったことも結果として残す（S3 Tables がプロパティを受け付けない等）
        info["error"] = f"{type(e).__name__}: {str(e)[:800]}"
    out["tables"][name] = info
    print(f"[write] {name}: {info.get('write_seconds')}s files={info.get('files')} bytes={info.get('bytes')} "
          f"shredded={info.get('parquet', {}).get('shredded_fields')} err={info.get('error')}")

for name, layout, shred, sort in PLAN:
    info = out["tables"][name]
    if "error" in info:
        continue
    for qname, desc, tmpl in vl.QUERIES:
        L = "variant" if layout.startswith("variant") else layout
        sql = tmpl(L, info["fqn"])
        try:
            r = vl.run_query(spark, f"{name}:{qname}", sql, repeat=repeat)
        except Exception as e:
            r = {"label": f"{name}:{qname}", "sql": sql, "error": f"{type(e).__name__}: {str(e)[:800]}"}
        r.update({"table": name, "query": qname, "desc": desc})
        out["queries"].append(r)
        print(f"[query] {name} {qname}: median={r.get('median')} err={r.get('error')}")

# 持ち方の間で結果が一致するか（同じデータなので一致するはず）。
# q6（全体を文字列に戻す）だけは一致しない: VARIANT はキーを名前順に並べ、数値の表記も正規化するため
check = {}
for qname, _, _ in vl.QUERIES:
    heads = {q["table"]: q.get("result_head") for q in out["queries"] if q["query"] == qname and "error" not in q}
    check[qname] = {"same_result": len({str(v) for v in heads.values()}) <= 1, "tables": list(heads)}
out["result_check"] = check

# VARIANT にすると元の JSON 文字列は保たれない、を数字で残す
sample_n = min(rows, 100000)
rt = src.limit(sample_n).selectExpr("js", "to_json(parse_json(js)) AS v")
out["roundtrip"] = {
    "sample_rows": sample_n,
    "identical_rows": rt.where("js = v").count(),
    "examples": [r.asDict() for r in rt.where("js <> v").limit(3).collect()],
}

cblib.write_results(a, "art11/layouts", out)
