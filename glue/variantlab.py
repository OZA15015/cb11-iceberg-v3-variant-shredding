"""
VARIANT のシュレッディング検証の部品（Glue でも手元でも同じコードで動く）

- 合成の EC サイトの行動ログ（イベントの種類ごとに payload の形が違う JSON）を作る
- 同じ payload を 4 通り（STRING / STRUCT / VARIANT / VARIANT+シュレッディング）で持つ
- クエリの時間と、実行計画のスキャン指標を取る
- Parquet のフッターを読み、どのキーが列として切り出されたか・列ごとのサイズを調べる

データはすべて合成。実データは一切使わない。
"""
import json
import statistics
import time
import urllib.request

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# --------------------------------------------------------------------------------------
# 1. 合成データ
# --------------------------------------------------------------------------------------

# (イベントの種類, 割合%)。割合の小さい種類だけが持つキーは「出現率の低いキー」になる
EVENT_MIX = [
    ("page_view", 30), ("search", 20), ("product_view", 20), ("add_to_cart", 10),
    ("remove_from_cart", 10), ("purchase", 5), ("refund", 3), ("review", 2),
]

# イベントの種類ごとに payload が持つキー（全種類共通: product_id, price, weight_kg）
EVENT_KEYS = {
    "page_view": ["referrer_product_id", "ref_channel", "dwell_ms"],
    "search": ["search_type"],
    "product_view": ["view_source"],
    "add_to_cart": ["coupon", "device"],
    "remove_from_cart": ["remove_reason"],
    "purchase": ["store_id"],
    "refund": ["store_id"],
    "review": ["rating", "points"],
}
COMMON_KEYS = ["product_id", "price", "weight_kg"]

# STRUCT で持つときのスキーマ（全キーの和集合。使わないキーは null）
STRUCT_DDL = (
    "product_id INT, price DOUBLE, weight_kg DOUBLE, referrer_product_id INT, ref_channel STRING, dwell_ms INT, "
    "search_type STRING, view_source STRING, coupon STRING, device STRUCT<app_ver: INT, os: STRING>, "
    "remove_reason STRING, store_id INT, rating INT, points INT"
)


def expected_key_ratio():
    """キーごとの出現率（%）。EVENT_MIX から計算する（記事の表と突き合わせる用）"""
    ratio = {k: 100 for k in COMMON_KEYS}
    for et, pct in EVENT_MIX:
        for k in EVENT_KEYS[et]:
            ratio[k] = ratio.get(k, 0) + pct
    return ratio


def gen_events(spark: SparkSession, rows: int, partitions: int, start_ts="2026-11-01 00:00:00", days=7) -> DataFrame:
    """event_id, event_ts, event_type, js（payload の JSON 文字列）を返す。決定的（同じ引数なら同じデータ）"""
    df = spark.range(0, rows, numPartitions=partitions)
    h = lambda salt: F.abs(F.xxhash64(F.col("id"), F.lit(salt)))  # noqa: E731
    bucket = (h(1) % 100).cast("int")
    et = None
    acc = 0
    for name, pct in EVENT_MIX:
        cond = bucket < (acc + pct)
        et = F.when(cond, F.lit(name)) if et is None else et.when(cond, F.lit(name))
        acc += pct
    pick = lambda salt, xs: F.element_at(F.array(*[F.lit(x) for x in xs]), (h(salt) % len(xs) + 1).cast("int"))  # noqa: E731
    df = df.select(
        F.col("id").alias("event_id"),
        (F.unix_timestamp(F.lit(start_ts)) + (F.col("id") * (days * 86400) / F.lit(max(rows, 1))).cast("long")).cast("timestamp").alias("event_ts"),
        et.alias("event_type"),
        (h(2) % 20000).cast("int").alias("product_id"),
        F.round(F.lit(100.0) + (h(3) % 961) / 10.0, 1).alias("price"),
        F.round((h(4) % 401) / 10.0, 1).alias("weight_kg"),
        (h(5) % 20000).cast("int").alias("referrer_product_id"),
        pick(6, ["search", "ad", "sns", "direct"]).alias("ref_channel_v"),
        pick(6, ["keyword", "category", "barcode", "voice"]).alias("search_type_v"),
        pick(6, ["top", "search", "recommend", "ranking"]).alias("view_source_v"),
        pick(6, ["price", "stock", "changed_mind", "duplicate"]).alias("remove_reason_v"),
        (h(7) % 200 + 10).cast("int").alias("dwell"),
        pick(8, ["none", "welcome", "seasonal", "member"]).alias("coupon_v"),
        (h(9) % 20 + 1).cast("int").alias("app_ver"),
        pick(10, ["ios", "android", "web"]).alias("os_v"),
        (h(11) % 2000).cast("int").alias("store_v"),
        (h(12) % 5 + 1).cast("int").alias("rating_v"),
        (h(13) % 500000).cast("int").alias("points_v"),
    )
    is_ = lambda *names: F.col("event_type").isin(*names)  # noqa: E731
    payload = F.struct(
        F.col("product_id"), F.col("price"), F.col("weight_kg"),
        F.when(is_("page_view"), F.col("referrer_product_id")).alias("referrer_product_id"),
        F.when(is_("page_view"), F.col("ref_channel_v")).alias("ref_channel"),
        F.when(is_("page_view"), F.col("dwell")).alias("dwell_ms"),
        F.when(is_("search"), F.col("search_type_v")).alias("search_type"),
        F.when(is_("product_view"), F.col("view_source_v")).alias("view_source"),
        F.when(is_("add_to_cart"), F.col("coupon_v")).alias("coupon"),
        F.when(is_("add_to_cart"), F.struct(F.col("app_ver").alias("app_ver"), F.col("os_v").alias("os"))).alias("device"),
        F.when(is_("remove_from_cart"), F.col("remove_reason_v")).alias("remove_reason"),
        F.when(is_("purchase", "refund"), F.col("store_v")).alias("store_id"),
        F.when(is_("review"), F.col("rating_v")).alias("rating"),
        F.when(is_("review"), F.col("points_v")).alias("points"),
    )
    # to_json は null のキーを書かない → イベントの種類ごとに形の違う JSON になる
    return df.select("event_id", "event_ts", "event_type", F.to_json(payload).alias("js"))


# --------------------------------------------------------------------------------------
# 2. 4 通りの持ち方
# --------------------------------------------------------------------------------------

LAYOUTS = ["string", "struct", "variant", "variant_shred"]


def to_layout(df: DataFrame, layout: str) -> DataFrame:
    base = [F.col("event_id"), F.col("event_ts"), F.col("event_type")]
    if layout == "string":
        return df.select(*base, F.col("js").alias("payload"))
    if layout == "struct":
        return df.select(*base, F.from_json(F.col("js"), STRUCT_DDL).alias("payload"))
    if layout.startswith("variant"):
        return df.select(*base, F.parse_json(F.col("js")).alias("payload"))
    raise ValueError(layout)


STRUCT_COLUMN_TYPE = (
    "STRUCT<product_id: INT, price: DOUBLE, weight_kg: DOUBLE, referrer_product_id: INT, ref_channel: STRING, dwell_ms: INT, "
    "search_type: STRING, view_source: STRING, coupon: STRING, device: STRUCT<app_ver: INT, os: STRING>, "
    "remove_reason: STRING, store_id: INT, rating: INT, points: INT>"
)


def payload_type(layout: str) -> str:
    """CREATE TABLE で使う payload 列の型"""
    return {"string": "STRING", "struct": STRUCT_COLUMN_TYPE}.get(layout, "VARIANT")


def field(layout: str, path: str, typ: str) -> str:
    """payload の中のキーを取り出す SQL 式（持ち方ごとに書き方が違う）"""
    if layout == "string":
        return f"try_cast(get_json_object(payload, '$.{path}') AS {typ})"
    if layout == "struct":
        return f"payload.{path}"
    return f"variant_get(payload, '$.{path}', '{typ}')"


def full_text(layout: str) -> str:
    """payload 全体を文字列に戻す式（シュレッディングした列を組み立て直すコストを見る）"""
    return "payload" if layout == "string" else "to_json(payload)"


# クエリ: (名前, 説明, SQL テンプレート)。{t} はテーブル名、{f(...)} はキーの取り出し式
QUERIES = [
    ("q1_common", "全行にあるキー（price）でイベント種類ごとの平均",
     lambda L, t: f"SELECT event_type, round(avg({field(L, 'price', 'double')}), 4) AS v FROM {t} GROUP BY event_type"),
    ("q1s_common_subquery", "q1 と同じ集計を、サブクエリで先にキーを取り出してから行う",
     lambda L, t: f"SELECT event_type, round(avg(v), 4) AS v FROM (SELECT event_type, {field(L, 'price', 'double')} AS v FROM {t}) GROUP BY event_type"),
    ("q2_30pct", "30% の行にあるキー（ref_channel）で件数",
     lambda L, t: f"SELECT {field(L, 'ref_channel', 'string')} AS k, count(*) AS n FROM {t} GROUP BY 1"),
    ("q3_8pct", "8% の行にしかないキー（store_id）で絞り込み",
     lambda L, t: f"SELECT count(*) AS n FROM {t} WHERE {field(L, 'store_id', 'int')} = 1234"),
    ("q4_nested", "入れ子のキー（device.os）で件数",
     lambda L, t: f"SELECT {field(L, 'device.os', 'string')} AS k, count(*) AS n FROM {t} GROUP BY 1"),
    ("q5_selective", "全行にあるキー（product_id）の狭い範囲で絞り込み",
     lambda L, t: f"SELECT count(*) AS n FROM {t} WHERE {field(L, 'product_id', 'int')} BETWEEN 100 AND 109"),
    ("q6_full", "payload 全体を文字列に戻す",
     lambda L, t: f"SELECT sum(length({full_text(L)})) AS n FROM {t}"),
]


# --------------------------------------------------------------------------------------
# 3. 書き込み先（Iceberg / 手元の Parquet）
# --------------------------------------------------------------------------------------

SHRED_PROP = "write.parquet.shred-variants"  # Iceberg のテーブルプロパティ（OSS の既定は false）。2026-12-13 までの結果は誤った名前 write.parquet.variant.shred で取得


class IcebergTarget:
    """S3 Tables または Glue Data Catalog 上の Iceberg v3 テーブル"""

    def __init__(self, spark, catalog: str, namespace: str, a: dict):
        self.spark, self.catalog, self.ns, self.a = spark, catalog, namespace, a
        self.kind = f"iceberg:{catalog}"

    def fqn(self, name):
        return f"{self.catalog}.{self.ns}.{name}"

    def write(self, name, df: DataFrame, payload_ddl: str, shred=None, extra_props=None):
        """テーブルを作り直して書く。shred=None はプロパティを付けない（エンジンの既定を見る）"""
        t = self.fqn(name)
        self.spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        props = {"format-version": "3", "write.distribution-mode": "none", **(extra_props or {})}
        if shred is not None:
            props[SHRED_PROP] = "true" if shred else "false"
        prop_sql = lambda d: ", ".join(f"'{k}'='{v}'" for k, v in d.items())  # noqa: E731
        ddl = f"CREATE TABLE {t} (event_id BIGINT, event_ts TIMESTAMP, event_type STRING, payload {payload_ddl}) USING iceberg"
        self.notes = []
        try:
            self.spark.sql(f"{ddl} TBLPROPERTIES ({prop_sql(props)})")
        except Exception as e:
            # 作成時にプロパティを受け付けない場合に備え、format-version だけで作ってから ALTER で設定する
            self.notes.append(f"create with properties failed, retried with ALTER: {type(e).__name__}: {str(e)[:300]}")
            self.spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
            self.spark.sql(f"{ddl} TBLPROPERTIES ('format-version'='3')")
            rest = {k: v for k, v in props.items() if k != "format-version"}
            if rest:
                self.spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ({prop_sql(rest)})")
        self._stop_maintenance(name)
        df.writeTo(t).append()
        return t

    def _stop_maintenance(self, name):
        """S3 Tables の自動コンパクションを止める（計測中にファイルが書き換わらないように）"""
        if self.catalog != "s3t":
            return
        try:
            import boto3
            boto3.client("s3tables", region_name=self.a["REGION"]).put_table_maintenance_configuration(
                tableBucketARN=self.a["TABLE_BUCKET_ARN"], namespace=self.ns, name=name,
                type="icebergCompaction", value={"status": "disabled"})
        except Exception as e:  # 止められなくても計測は続ける（結果に残す）
            self.notes.append(f"could not disable compaction: {type(e).__name__}: {str(e)[:300]}")
            print(f"WARN: could not disable compaction for {name}: {e}")

    def files(self, name):
        rows = self.spark.sql(f"SELECT file_path, file_size_in_bytes, record_count FROM {self.fqn(name)}.files").collect()
        return [(r.file_path, int(r.file_size_in_bytes), int(r.record_count)) for r in rows]

    def properties(self, name):
        return {r[0]: r[1] for r in self.spark.sql(f"SHOW TBLPROPERTIES {self.fqn(name)}").collect()}


class LocalParquetTarget:
    """手元確認用: Iceberg を使わず Spark 自身の Parquet 書き込みで同じ実験を流す。
    シュレッディングはテーブルプロパティではなく Spark の設定 spark.sql.variant.writeShredding.enabled で切り替わる"""

    def __init__(self, spark, base_dir: str):
        self.spark, self.base = spark, base_dir.rstrip("/")
        self.kind = "local:spark-parquet"

    def fqn(self, name):
        return f"local_{name}"

    def write(self, name, df: DataFrame, payload_ddl: str, shred=None, extra_props=None):
        path = f"{self.base}/{name}"
        key = "spark.sql.variant.writeShredding.enabled"
        before = self.spark.conf.get(key)
        if shred is not None:
            self.spark.conf.set(key, "true" if shred else "false")
        try:
            df.write.mode("overwrite").parquet(path)
        finally:
            self.spark.conf.set(key, before)
        self.spark.read.parquet(path).createOrReplaceTempView(self.fqn(name))
        return self.fqn(name)

    def files(self, name):
        df = self.spark.read.parquet(f"{self.base}/{name}")
        jvm = self.spark._jvm
        conf = self.spark.sparkContext._jsc.hadoopConfiguration()
        out = []
        for p in sorted(df.inputFiles()):
            hp = jvm.org.apache.hadoop.fs.Path(p)
            size = hp.getFileSystem(conf).getFileStatus(hp).getLen()
            out.append((p, int(size), None))
        return out

    def properties(self, name):
        return {"spark.sql.variant.writeShredding.enabled(default)": self.spark.conf.get("spark.sql.variant.writeShredding.enabled"),
                "spark.sql.variant.inferShreddingSchema": self.spark.conf.get("spark.sql.variant.inferShreddingSchema")}


# --------------------------------------------------------------------------------------
# 4. 計測
# --------------------------------------------------------------------------------------

def _scala_map_to_dict(spark, m):
    conv = spark._jvm.scala.jdk.javaapi.CollectionConverters.asJava(m)
    return {k: conv.get(k) for k in conv.keySet()}


def scan_metrics(spark, df: DataFrame):
    """実行済みの計画から、スキャンのノード名・読む列（ReadSchema）・指標を取る"""
    out = []
    try:
        plan = df._jdf.queryExecution().executedPlan()
        leaves = spark._jvm.scala.jdk.javaapi.CollectionConverters.asJava(plan.collectLeaves())
        for node in leaves:
            metrics = {k: int(v.value()) for k, v in _scala_map_to_dict(spark, node.metrics()).items()}
            # schema: スキャンが実際に返す列の型。Parquet（DSv1）でも Iceberg（DSv2）でも取れる。
            # VARIANT の中のキーだけを読めていれば payload:struct<0:double> のようになる
            out.append({"node": node.nodeName(), "simple": node.simpleString(400),
                        "schema": node.schema().simpleString(), "metrics": metrics})
    except Exception as e:
        out.append({"error": f"{type(e).__name__}: {str(e)[:300]}"})
    return out


def read_schema(scan):
    """スキャンのノードから、実際に読む列（ReadSchema）を取り出す。VARIANT の中のキーを読み分けているかがわかる"""
    for n in scan:
        if "Scan" in n.get("node", "") and n.get("schema"):
            return n["schema"]
    for n in scan:
        simple = n.get("simple", "")
        if "ReadSchema: " in simple:
            return simple.split("ReadSchema: ", 1)[1]
    return None


def _stage_input(spark, group):
    """Spark の REST API から、ジョブグループのステージが読んだバイト数を合計する（参考値）"""
    sc = spark.sparkContext
    url = sc.uiWebUrl
    if not url:
        return None
    try:
        base = f"{url}/api/v1/applications/{sc.applicationId}"
        jobs = json.load(urllib.request.urlopen(f"{base}/jobs", timeout=10))
        sids = {s for j in jobs if j.get("jobGroup") == group for s in j["stageIds"]}
        stages = json.load(urllib.request.urlopen(f"{base}/stages", timeout=10))
        return {"inputBytes": sum(s["inputBytes"] for s in stages if s["stageId"] in sids),
                "inputRecords": sum(s["inputRecords"] for s in stages if s["stageId"] in sids)}
    except Exception:
        return None


def run_query(spark, label, sql, repeat=3, warmup=1):
    """warmup 回流してから repeat 回測る。時間は中央値。結果の値も残す（持ち方の間で一致するか確かめる）"""
    sc = spark.sparkContext
    times, last_df, rows = [], None, None
    for i in range(warmup + repeat):
        group = f"{label}#{i}"
        sc.setJobGroup(group, group)
        t0 = time.time()
        df = spark.sql(sql)
        rows = df.collect()
        el = time.time() - t0
        if i >= warmup:
            times.append(round(el, 3))
            last_df, last_group = df, group
    sc.setJobGroup("idle", "idle")
    result = sorted([tuple(str(x) for x in r) for r in rows])[:20]
    return {
        "label": label, "sql": sql, "seconds": times, "median": statistics.median(times),
        "result_head": result, "result_rows": len(rows),
        "scan": (scan := scan_metrics(spark, last_df)), "read_schema": read_schema(scan),
        "stage_input": _stage_input(spark, last_group),
    }


# --------------------------------------------------------------------------------------
# 5. Parquet のフッター解析（どのキーが列として切り出されたか）
# --------------------------------------------------------------------------------------

def shredded_fields(column_paths, root="payload"):
    """列のパス（payload.typed_value.ue.typed_value.cat.typed_value など）から、
    切り出されたキー（ue.cat）を取り出す。Parquet の Variant シュレッディングの形に従う:
      <root>.metadata / <root>.value / <root>.typed_value.<key>.(value|typed_value) ..."""
    keys = set()
    for p in column_paths:
        parts = p.split(".")
        if not parts or parts[0] != root or parts[-1] != "typed_value" or len(parts) < 4:
            continue
        segs = parts[1:]
        # typed_value / value の間に挟まったものがキー名
        names, i = [], 0
        while i < len(segs):
            if segs[i] == "typed_value" and i + 1 < len(segs) and segs[i + 1] not in ("typed_value", "value", "element", "list"):
                names.append(segs[i + 1])
                i += 2
            else:
                i += 1
        if names:
            keys.add(".".join(names))
    return sorted(keys)


def _open_footer_reader(spark, p):
    """Hadoop のファイルシステムで開く。s3:// を開けない環境では、boto3 で一時的にダウンロードして開く"""
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    open_ = lambda path: jvm.org.apache.parquet.hadoop.ParquetFileReader.open(  # noqa: E731
        jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(jvm.org.apache.hadoop.fs.Path(path), conf))
    try:
        return open_(p), None
    except Exception as first:
        if not p.startswith("s3"):
            raise
        import os
        import tempfile

        import boto3
        bucket, key = p.split("://", 1)[1].split("/", 1)
        local = os.path.join(tempfile.mkdtemp(), os.path.basename(key))
        boto3.client("s3").download_file(bucket, key, local)
        return open_("file://" + local), f"opened via download ({type(first).__name__})"


def inspect_parquet(spark, paths, root="payload", max_files=3):
    """Parquet のフッターを JVM で読む（Glue でも pyarrow なしで動く）。
    列ごとの圧縮後サイズ・型・統計の有無を、ファイルをまたいで合計する"""
    cols, schema_text, inspected, errors = {}, None, [], []
    for p in paths[:max_files]:
        try:
            rd, note = _open_footer_reader(spark, p)
            if note:
                errors.append({"file": p, "note": note})
            try:
                ft = rd.getFooter()
                if schema_text is None:
                    schema_text = ft.getFileMetaData().getSchema().toString()
                for b in ft.getBlocks():
                    for c in b.getColumns():
                        path = c.getPath().toDotString()
                        st = c.getStatistics()
                        d = cols.setdefault(path, {"type": c.getPrimitiveType().toString().split(" ", 2)[1] if c.getPrimitiveType() else "?",
                                                   "logical": str(c.getPrimitiveType().getLogicalTypeAnnotation() or ""),
                                                   "bytes": 0, "values": 0, "nulls": 0, "has_min_max": False})
                        d["bytes"] += int(c.getTotalSize())
                        d["values"] += int(c.getValueCount())
                        d["nulls"] += int(st.getNumNulls()) if st is not None and st.isNumNullsSet() else 0
                        d["has_min_max"] = d["has_min_max"] or bool(st is not None and st.hasNonNullValue())
            finally:
                rd.close()
            inspected.append(p)
        except Exception as e:
            errors.append({"file": p, "error": f"{type(e).__name__}: {str(e)[:300]}"})
    payload_cols = {k: v for k, v in cols.items() if k == root or k.startswith(root + ".")}
    total = sum(v["bytes"] for v in payload_cols.values()) or 1
    return {
        "files_inspected": inspected, "errors": errors,
        "shredded_fields": shredded_fields(list(payload_cols)),
        "payload_bytes": sum(v["bytes"] for v in payload_cols.values()),
        "columns": {k: {**v, "share_pct": round(100 * v["bytes"] / total, 1)} for k, v in sorted(payload_cols.items())},
        "other_columns_bytes": sum(v["bytes"] for k, v in cols.items() if k not in payload_cols),
        "schema": schema_text,
    }


def typed_value_types(inspection):
    """切り出されたキーごとに、typed_value の型（int64 / DECIMAL(18,1) など）を返す"""
    out = {}
    for path, c in inspection["columns"].items():
        keys = shredded_fields([path])
        if keys and path.endswith(".typed_value"):
            out[keys[0]] = f"{c['type']}{(' ' + c['logical']) if c['logical'] else ''}"
    return out
