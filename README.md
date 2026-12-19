# Iceberg v3 VARIANT シュレッディング 検証環境

Iceberg v3 の VARIANT 型を**シュレッディングすると読み取りがどこまで速くなるのか**、**どのキーが・どの型で列として切り出されるのか**を、Parquet のファイルの中まで確かめるためのリポジトリです。

- 記事（下書き）: [`article/article.md`](article/article.md)
- 検証環境: AWS CDK（**L1 コンストラクトのみ**）、スタック 1 つ
- データ: 合成の EC サイトの行動ログ（イベントの種類ごとに payload の形が違う JSON）。実データは使わない
- 手元での確認: OSS の Spark 4.1.1（Iceberg なし）で同じ実験が動く。結果は [`results/local/report.md`](results/local/report.md)

## 実験

| ジョブ | 内容 |
|---|---|
| `cb11-layouts`（実験1） | 同じ JSON を STRING / STRUCT / VARIANT / VARIANT+シュレッディングで持ち、7 つのクエリの時間・読んだ列・読み飛ばしたファイル・サイズを比べる |
| `cb11-rules`（実験2） | 1 テーブル = 1 ファイルで書き、出現率・型の混在・小数・入れ子・先頭の行・キーの数で、どのキーが切り出されるかを Parquet のフッターから調べる |

実験1で作るテーブル:

| テーブル | payload | シュレッディング |
|---|---|---|
| `e1_string` | STRING | – |
| `e1_struct` | STRUCT（全キーの和集合） | – |
| `e1_variant` | VARIANT | `write.parquet.shred-variants=false` |
| `e1_variant_shred` | VARIANT | `write.parquet.shred-variants=true` |
| `e1_variant_default` | VARIANT | プロパティを付けない（エンジンの既定を見る） |
| `e1_variant_sorted` | VARIANT | true、product_id で並べて書く（ファイルの読み飛ばしを見る） |

## 作られるリソース

すべて 1 つのスタック `Cb11-IcebergV3Variant` にまとまっていて、名前は `cb11-` / `cb11_` で始まります。

| 種類 | 名前 | 用途 |
|---|---|---|
| S3 バケット | `cb11-lake-<ACCOUNT>-<REGION>` | スクリプト、Glue Data Catalog 側の Iceberg、結果 |
| Glue データベース | `cb11_db` | `--CATALOG glue_catalog` で書くとき |
| S3 Tables | テーブルバケット `cb11-tables`、namespace `cb11_ns` | 既定の書き込み先 |
| IAM ロール | `cb11-glue-job-role` | Glue ジョブ用 |
| Glue ジョブ | `cb11-layouts`（Glue 6.0、G.1X × 10） | 実験1 |
| Glue ジョブ | `cb11-rules`（Glue 6.0、G.1X × 2） | 実験2 |

## ディレクトリ構成

```
.
├── README.md
├── article/article.md
├── cdk/                         # AWS CDK（L1 のみ）
│   ├── bin/app.ts
│   └── lib/
│       ├── base.ts              # 土台: S3 / Glue DB / S3 Tables / Glue ロール
│       ├── l1-helpers.ts        # Glue ジョブ（CfnJob）を作る関数
│       └── stack.ts             # Glue ジョブ 2 つ
├── glue/
│   ├── cblib.py                 # 引数、Spark セッション（S3 Tables / Glue Data Catalog / 手元）、結果の保存
│   ├── variantlab.py            # データ生成、4 通りの持ち方、クエリ、計測、Parquet のフッター解析
│   ├── art11_layouts.py         # 実験1
│   └── art11_rules.py           # 実験2
├── tests/test_variantlab.py     # 手元のテスト（pytest）
├── tools/art11_report.py        # 結果の JSON → 記事に貼る Markdown の表
├── scripts/
│   ├── upload_assets.sh         # glue/ を S3 に置く
│   ├── run.sh                   # Glue ジョブを流して、終わったら結果を results/aws/ に取ってくる
│   ├── run_local.sh             # 手元で同じ実験を流す
│   └── cleanup.sh               # S3 Tables のテーブルも消してから destroy
└── results/local/               # 手元（Spark 4.1.1）の結果と report.md
```

## 前提

- Node.js 22 以上、Python 3.11 以上（`pip install boto3`）、AWS CLI v2
- デプロイ先アカウントで `npx cdk bootstrap` 済み
- S3 Tables を Glue の Iceberg REST エンドポイントから使えるように、テーブルバケットの AWS 分析サービスとの統合を有効にしておく
- 手元で試す場合: Java 17 以上、`pip install pyspark==4.1.1 pytest`

## 使い方

```bash
# 1. デプロイ（行数やワーカー数は -c rows=... -c workers=... で変えられる）
cd cdk && npm install && npx cdk deploy && cd ..
./scripts/upload_assets.sh

# 2. 実験2（数分）→ 実験1（3,000 万行。最初は --ROWS 1000000 で小さく試すのがおすすめ）
./scripts/run.sh rules
./scripts/run.sh layouts --ROWS 1000000
./scripts/run.sh layouts

# Glue Data Catalog（汎用 S3）にも書いて比べる場合
./scripts/run.sh rules --CATALOG glue_catalog

# 3. 記事に貼る表を作る
python3 tools/art11_report.py results/aws
```

結果は `s3://cb11-lake-<ACCOUNT>-<REGION>/results/art11/{layouts,rules}/` に JSON で残り、`run.sh` が `results/aws/` に取ってきます。記事の表は `tools/art11_report.py` で JSON から作ります（数字を手で書き写さない）。

手元で試す場合:

```bash
./scripts/run_local.sh        # テスト → 実験2 → 実験1（20 万行）→ results/local/report.md
PYTHONPATH=glue python3 glue/art11_layouts.py --LOCAL true --ROWS 2000000 --PARTITIONS 8   # 記事の手元の数字
```

手元では Iceberg を使わず、Spark 4.1.1 自身の Parquet 書き込み（`spark.sql.variant.writeShredding.enabled`）で同じ実験を流します。Maven Central から Iceberg の jar を取れない環境でも、データ生成・計測・ファイル解析のコードを確かめられるようにするためです。

## 計測の決めごと

- AQE は止める（実行計画からスキャンの指標を取るため、ぶれを減らすため）
- 各クエリは warm-up 1 回のあと 3 回測り、中央値を使う
- S3 Tables は、テーブルを作った直後に自動コンパクションを止める（計測中にファイルが書き換わらないように）
- 持ち方の間でクエリの結果が一致するかを毎回確かめる（q6 は VARIANT がキーの順序と数値の表記を変えるため一致しない）

## 費用の注意

- 実験1は既定で 3,000 万行、G.1X × 10 ワーカーです。1 回あたり 1 時間程度を見込んでいます【要確認：実測の時間と費用】。最初は `--ROWS 1000000` で流してください。
- S3 Tables は保存した分だけ課金されます。測り終えたら `./scripts/cleanup.sh` で消してください。

## 後片付け

```bash
./scripts/cleanup.sh
```

S3 Tables は Spark が作ったテーブルが残っていると namespace やテーブルバケットを消せないため、スクリプトで先に削除してから `cdk destroy` します。バケットの `results/` も消えるので、必要なら先に `./scripts/run.sh` で取ってきておいてください。

> 注意：`results/aws/` の Glue の結果（2026-12-13 取得）は、誤ったプロパティ名 `write.parquet.variant.shred` で書いたテーブルのものです。Iceberg はこの名前を認識しないため、Glue 6.0 では設定に関係なく、すべての VARIANT のテーブルが自動でシュレッディングされています。
