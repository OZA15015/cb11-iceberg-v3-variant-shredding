"""
記事11 実験2: 「自動シュレッディング」はどのキーを、どの型で切り出すのか

1 テーブル = 1 ファイルで書き、Parquet のフッターから切り出された列を読む。
Iceberg 1.11 のシュレッディング（apache/iceberg#14297）の説明にある規則を、実データで確かめる。
  - 出現率が 10% 未満のキーは切り出さない
  - 型が混ざるキーは、一番多い型で切り出す
  - 小数は精度と桁数がそろっているときだけ切り出す
  - 切り出す列は 300 個まで
  - 最初の何行かをためて、そこからスキーマを決める（ためる行数は書かれていない）

  r_freq          出現率 1 / 5 / 9 / 10 / 11 / 20 / 50 / 100% のキー
  r_types         int と string が 7:3 / 5:5、int と double が 6:4 で混ざるキー
  r_decimal       小数の桁数がそろう / ばらばら、指数表記の数値
  r_nested        入れ子のオブジェクト、配列、深い入れ子
  r_order_p<N>    先頭 N 行にはなく、それ以降は全行にあるキー（ためる行数を探る。
                  Spark 単体では「先頭 4096 行の 10% 以上」なので 3686 と 3687 が境目になる）
  r_width         400 種類のキーがすべての行にある（上限 300 を確かめる）
  r_default       r_freq と同じデータを、プロパティなしで書く（エンジンの既定）
  r_off           r_freq と同じデータを、shred=false で書く

手元: python glue/art11_rules.py --LOCAL true
"""
import time

import cblib
import variantlab as vl
from pyspark.sql import functions as F

DEFAULTS = {"ROWS": "200000", "WIDTH_ROWS": "20000", "CATALOG": "s3t", "ORDER_PREFIXES": "1000,3686,3687,10000,50000,100000"}
LOCAL_DEFAULTS = {"WAREHOUSE": "spark-warehouse"}
a = cblib.args(list(DEFAULTS), {**DEFAULTS, **(LOCAL_DEFAULTS if cblib.wants_local() else {})})
local = cblib.is_local(a)
spark = cblib.spark_session(a, "art11-rules")
rows, width_rows = int(a["ROWS"]), int(a["WIDTH_ROWS"])

if local:
    target = vl.LocalParquetTarget(spark, f"{a['WAREHOUSE']}/art11_rules")
else:
    ns = a["S3T_NAMESPACE"] if a["CATALOG"] == "s3t" else a["GLUE_DB"]
    target = vl.IcebergTarget(spark, a["CATALOG"], ns, a)


def kv(name, value_sql, cond_sql="true"):
    """"name":<value> の断片（条件に合わない行では null → concat_ws で消える）"""
    return f"CASE WHEN {cond_sql} THEN concat('\"{name}\":', {value_sql}) END"


def build(n, parts_sql):
    """id 順に並んだ 1 パーティションの DataFrame（1 ファイルで書くため）。js は JSON 文字列"""
    body = ", ".join(parts_sql)
    return spark.range(0, n, numPartitions=1).selectExpr(
        "id AS event_id", "timestamp_seconds(1793491200 + id) AS event_ts",
        "'rules' AS event_type", f"concat('{{', concat_ws(',', {body}), '}}') AS js")


INT = "cast(id % 1000 AS string)"
STR = "concat('\"s', cast(id % 100 AS string), '\"')"

EXPERIMENTS = {}
freq_keys = {f"f{p:03d}": p for p in [1, 5, 9, 10, 11, 20, 50, 100]}
freq_parts = [kv("base", INT)] + [kv(k, INT, f"id % 100 < {p}") for k, p in freq_keys.items()]
EXPERIMENTS["r_freq"] = (rows, freq_parts, list(freq_keys), True)
EXPERIMENTS["r_default"] = (rows, freq_parts, list(freq_keys), None)
EXPERIMENTS["r_off"] = (rows, freq_parts, list(freq_keys), False)

EXPERIMENTS["r_types"] = (rows, [
    kv("base", INT),
    f"CASE WHEN id % 10 < 7 THEN concat('\"int_str_70_30\":', {INT}) ELSE concat('\"int_str_70_30\":', {STR}) END",
    f"CASE WHEN id % 2 = 0 THEN concat('\"int_str_50_50\":', {INT}) ELSE concat('\"int_str_50_50\":', {STR}) END",
    f"CASE WHEN id % 10 < 6 THEN concat('\"int_dbl_60_40\":', {INT}) ELSE concat('\"int_dbl_60_40\":', cast(id % 1000 AS string), '.5') END",
    f"CASE WHEN id % 10 < 4 THEN concat('\"int_dbl_40_60\":', {INT}) ELSE concat('\"int_dbl_40_60\":', cast(id % 1000 AS string), '.5') END",
    kv("bool", "CASE WHEN id % 2 = 0 THEN 'true' ELSE 'false' END"),
], ["int_str_70_30", "int_str_50_50", "int_dbl_60_40", "int_dbl_40_60", "bool"], True)

EXPERIMENTS["r_decimal"] = (rows, [
    kv("base", INT),
    kv("dec_scale1", "concat('-', cast(id % 1000 AS string), '.5')"),
    kv("dec_scale_mixed", "CASE WHEN id % 2 = 0 THEN concat(cast(id % 1000 AS string), '.5') ELSE concat(cast(id % 1000 AS string), '.25') END"),
    kv("dec_trailing_zero", "concat(cast(id % 1000 AS string), '.0')"),
    kv("exp_notation", "concat(cast(id % 9 + 1 AS string), '.5E3')"),
], ["dec_scale1", "dec_scale_mixed", "dec_trailing_zero", "exp_notation"], True)

EXPERIMENTS["r_nested"] = (rows, [
    kv("base", INT),
    kv("device", f"concat('{{\"app_ver\":', {INT}, ',\"os\":', {STR}, '}}')"),
    kv("arr", "concat('[', cast(id % 10 AS string), ',', cast(id % 7 AS string), ']')"),
    kv("deep", f"concat('{{\"a\":{{\"b\":{{\"c\":', {INT}, '}}}}}}')"),
    kv("device_sometimes", f"concat('{{\"app_ver\":', {INT}, '}}')", "id % 100 < 30"),
], ["device.app_ver", "device.os", "arr", "deep.a.b.c", "device_sometimes.app_ver"], True)

for p in [int(x) for x in a["ORDER_PREFIXES"].split(",") if x]:
    if p < rows:
        EXPERIMENTS[f"r_order_p{p}"] = (rows, [kv("base", INT), kv("late", INT, f"id >= {p}")], ["late"], True)

EXPERIMENTS["r_width"] = (width_rows, [kv(f"k{i:03d}", INT) for i in range(400)], [f"k{i:03d}" for i in range(400)], True)

out = {"engine": target.kind, "spark_version": spark.version, "experiments": {}}
for name, (n, parts, keys, shred) in EXPERIMENTS.items():
    info = {"rows": n, "shred_prop": shred}
    t0 = time.time()
    try:
        src = build(n, parts)
        df = src.select("event_id", "event_ts", "event_type", F.parse_json("js").alias("payload"))
        fq = target.write(name, df, "VARIANT", shred=shred)
        info["write_seconds"] = round(time.time() - t0, 1)
        files = target.files(name)
        info["files"] = len(files)
        insp = vl.inspect_parquet(spark, [f[0] for f in files], max_files=3)
        info["shredded_fields"] = insp["shredded_fields"]
        info["typed_value_types"] = vl.typed_value_types(insp)
        info["payload_bytes"] = insp["payload_bytes"]
        info["parquet_errors"] = insp["errors"]
        info["properties"] = target.properties(name)
        info["notes"] = getattr(target, "notes", [])
        if name != "r_width":
            info["schema"] = insp["schema"]
        # 読み戻し: キーごとに「値が入っている行数」が元の JSON と一致するか（切り出しても値が欠けないこと）
        checks = {}
        written = spark.table(fq)
        joined = written.join(src.select("event_id", "js"), "event_id")
        for k in keys[:20]:
            got = joined.selectExpr(f"count(variant_get(payload, '$.{k}', 'variant'))").first()[0]
            exp = joined.selectExpr(f"count(get_json_object(js, '$.{k}'))").first()[0]
            checks[k] = {"variant_non_null": got, "json_non_null": exp, "match": got == exp}
        info["readback"] = checks
    except Exception as e:
        info["error"] = f"{type(e).__name__}: {str(e)[:800]}"
    out["experiments"][name] = info
    shown = info.get("shredded_fields")
    if name == "r_width" and shown is not None:
        shown = f"{len(shown)} keys"
    print(f"[{name}] shredded={shown} types={info.get('typed_value_types') if name != 'r_width' else '...'} err={info.get('error')}")

cblib.write_results(a, "art11/rules", out)
