"""手元で動くテスト（pyspark が必要: pip install pyspark==4.1.1）

python -m pytest -q tests
"""
import glob
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "glue"))
import variantlab as vl  # noqa: E402


def test_shredded_fields_parses_parquet_paths():
    paths = [
        "payload.metadata", "payload.value",
        "payload.typed_value.product_id.value", "payload.typed_value.product_id.typed_value",
        "payload.typed_value.device.value",
        "payload.typed_value.device.typed_value.app_ver.value", "payload.typed_value.device.typed_value.app_ver.typed_value",
        "payload.typed_value.arr.typed_value.list.element.typed_value",
        "payload.typed_value.deep.typed_value.a.typed_value.b.typed_value.c.typed_value",
        "event_id",
    ]
    assert vl.shredded_fields(paths) == ["arr", "deep.a.b.c", "device.app_ver", "product_id"]


def test_shredded_fields_ignores_unshredded_variant():
    assert vl.shredded_fields(["payload.metadata", "payload.value"]) == []


def test_expected_key_ratio():
    r = vl.expected_key_ratio()
    assert r["product_id"] == 100
    assert r["ref_channel"] == 30
    assert r["coupon"] == 10
    assert r["store_id"] == 8  # purchase 5% + refund 3%: 10% を下回る
    assert r["rating"] == 2
    assert sum(p for _, p in vl.EVENT_MIX) == 100


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "true").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s


def test_generator_matches_event_mix(spark):
    df = vl.gen_events(spark, 100000, 2)
    got = {r.event_type: r["count"] for r in df.groupBy("event_type").count().collect()}
    for et, pct in vl.EVENT_MIX:
        assert abs(got[et] / 100000 * 100 - pct) < 1.0, (et, got[et])
    # 種類ごとのキーだけが入っている
    r = df.where("event_type = 'purchase'").first()
    assert '"store_id"' in r.js and '"ref_channel"' not in r.js


def test_layouts_return_same_values(spark):
    src = vl.gen_events(spark, 5000, 1)
    for L in ["string", "struct", "variant"]:
        vl.to_layout(src, L).createOrReplaceTempView(f"t_{L}")
    vals = {}
    for L in ["string", "struct", "variant"]:
        q = vl.QUERIES[2][2](L, f"t_{L}")  # q3: 8% のキーで絞り込み
        vals[L] = spark.sql(q).first()[0]
    assert len(set(vals.values())) == 1, vals


def test_inspect_parquet_finds_shredded_columns(spark, tmp_path):
    path = str(tmp_path / "v")
    spark.conf.set("spark.sql.variant.writeShredding.enabled", "true")
    spark.range(0, 5000, numPartitions=1).selectExpr(
        "parse_json(concat('{\"a\":', cast(id AS string), ',\"b\":\"x\"}')) AS payload").write.parquet(path)
    files = ["file://" + f for f in glob.glob(path + "/*.parquet")]
    insp = vl.inspect_parquet(spark, files)
    assert insp["shredded_fields"] == ["a", "b"]
    assert vl.typed_value_types(insp)["a"] == "int64"
