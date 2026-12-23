---
title: "JSONをそのまま入れても速く読める？Iceberg v3の新しい型を試したら、意外な落とし穴があった！"
emoji: "🧩"
type: "tech"
topics: ["aws", "iceberg", "glue", "parquet", "dataengineering"]
published: true
---

## はじめに

通信キャリアでデータ基盤の開発・運用をしている小澤です。2025-2026 Japan AWS Top Engineers (AI/ML Data Engineer)、2024-2026 Japan All AWS Certifications Engineers、2024 Japan AWS Jr. Champions に選出いただいており、BigData-JAWS の運営にも携わっています。

形がバラバラの JSON を、スキーマを決めずに 1 つの列に入れられたら楽ですよね。Iceberg v3 の VARIANT 型がそれで、2026年8月には Glue 6.0 も「自動シュレッディング」付きで対応しました。

そこで本記事では、**Glue 6.0 で VARIANT を書くと、何が列として切り出され、どこまで速く読めるのか**を、Parquet の中身まで開いて確かめてみました！

結論から言うと、**Glue 6.0 では何も設定しなくてもシュレッディングされ、ファイルには列ができていました。ところが読み取りではその列が使われず、STRUCT の4〜10倍遅いまま**でした。同じファイルでも、Iceberg を入れていない Spark 4.1.1 なら列だけを読めました。一方、Iceberg を入れた Spark 4.1.1 では Glue と同じく全体を読んだので、足りていないのは Glue ではなく、Iceberg 経由の読み取りです・・・！

コードと結果は GitHub に置いています。

- [OZA15015/cb11-iceberg-v3-variant-shredding](https://github.com/OZA15015/cb11-iceberg-v3-variant-shredding)

:::message
2026年12月時点の Glue 6.0（東京リージョン、S3 Tables）と、Iceberg を入れずに自分のマシンで動かした Spark 4.1.1 での結果です。
:::

:::message
2026/12/23 追記：X でいただいたコメントをもとに、Glue 6.0 と同じ Spark 4.1.1 + Iceberg 1.11.0 でも試し、3-3 に追加しました。初版では「列を使っていないのは Glue の読み取り側」と書いていましたが、Iceberg を入れた Spark でも同じ挙動だったため、原因の書き方を直しています。
:::

## 1. VARIANT とシュレッディングとは？

イベントごとにキーが違う JSON を Iceberg に入れるとき、これまでの選択肢は STRING か STRUCT でした。

| 型 | スキーマ | キーが増えたとき | 読む速さ |
|---|---|---|---|
| STRING | 不要 | そのまま入る | 遅い（読むたびに JSON を解析する） |
| STRUCT | 全キーを先に決める | テーブルの変更が必要。使わないキーも全部 null で持つ | 速い |
| **VARIANT** | **不要** | **そのまま入る** | **STRING より速い**（入れるときに解析し、型付きのバイナリで持つ） |

VARIANT は、スキーマを決めなくていい STRING の手軽さと、読むたびに解析しなくていい速さを両立させる型です。今回の結果でも、シュレッディングなしの VARIANT は、STRING より1.2〜1.5倍（Glue）、3〜8倍（Iceberg を入れていない Spark 4.1.1）速く読めました。

入れる前のデータは JSON ですが、VARIANT は入れるときに中身を解析して、型付きのバイナリにして保存します。

```sql
-- テーブルを作るとき：payload 列を VARIANT 型にする（Iceberg v3 が必要）
CREATE TABLE t (event_id BIGINT, event_ts TIMESTAMP, event_type STRING, payload VARIANT)
USING iceberg TBLPROPERTIES ('format-version' = '3');
-- 入れるとき：JSON の文字列を parse_json で VARIANT に変換する
INSERT INTO t SELECT ..., parse_json('{"product_id":10266, "price":117.1, "rating":4}');
-- 読むとき：variant_get でキーを指定して取り出す
SELECT variant_get(payload, '$.price', 'double') FROM t;   -- → 117.1
```

ただ、キーを 1 つ読むにも中身を探すので、STRUCT よりは遅くなります。

そこで使うのがシュレッディングです。よく出てくるキーの値を、書き込みのときに専用の列（`typed_value`）に分けて保存します。たとえば次の 1 行の場合です。

```json
{"product_id":10266, "price":117.1, "rating":4}
```

| 列 | シュレッディングなし | シュレッディングあり |
|---|---|---|
| value（バイナリ） | product_id、price、rating の全部 | rating だけ |
| typed_value.product_id | ― | 10266 |
| typed_value.price | ― | 117.1 |

読むときは列を合わせて元の形に戻すので、中身は変わりません。読む側が product_id や price の列だけを読めば、STRUCT に近い速さになる仕組みです。

ただ、どのキーが列になるかも、読む側がそれを使うかも、エンジン次第です。

## 2. 検証の方法

### 実験は 2 つ

| 実験 | 確かめること | やり方 |
|---|---|---|
| 実験1：読み取りの速さ | STRING・STRUCT と比べてどれくらい速いか。列が読み取りで使われるか | 4通りの型で書いたテーブルに同じクエリを流し、時間と実際に読んだ列（ReadSchema）を比べる |
| 実験2：どのキーが列になるか | 列にするキーを自動で選ぶときの、決め方のルール | キーが出てくる行の割合などを少しずつ変えたテーブルを作り、ファイルを開いてどのキーが列になったかを見る |

![検証の全体図](/images/iceberg-v3-variant-shredding/overview.png)

どちらも Glue 6.0（G.1X × 10、3,000万行）と、Iceberg を入れずに自分のマシンで動かした Spark 4.1.1（200万行）で流しました。以下、後者を「Spark 単体」と呼びます。Spark 4.1 には Spark 自身のシュレッディングの実装があるので、比べると Glue（Iceberg）との違いが見えます。

### データとテーブル

データは、EC サイトの行動ログを想定した合成データです。各行は event_id、event_ts、event_type と、イベントの中身を JSON で持つ payload の4列で、page_view や purchase など8種類のイベントごとに payload のキーが違います。

```json
{"product_id":10266,"price":117.1,"weight_kg":7.9,"referrer_product_id":9934,"ref_channel":"search","dwell_ms":203}
```

カート追加（add_to_cart）の行にだけ、どの端末から操作したかを表す `device` があり、その中に `os`（ios / android / web）が入っています。

キーごとの出現率は、product_id や price が全行、ref_channel が30%、store_id（購入と返品だけ）が8%、rating が2%です。

このデータを、payload 列の型だけ変えて4つのテーブルに書きました。

![テーブルの構成](/images/iceberg-v3-variant-shredding/tables.png)

| テーブル | event_id | event_ts | event_type | payload |
|---|---|---|---|---|
| e1_string | BIGINT | TIMESTAMP | STRING | **STRING** |
| e1_struct | BIGINT | TIMESTAMP | STRING | **STRUCT**（14キーを先に定義） |
| e1_variant | BIGINT | TIMESTAMP | STRING | **VARIANT**（シュレッディングなし） |
| e1_variant_shred | BIGINT | TIMESTAMP | STRING | **VARIANT**（シュレッディングあり） |

シュレッディングのあり・なしは、Glue ではテーブルプロパティ `write.parquet.shred-variants`、Spark 単体では Spark の設定 `spark.sql.variant.writeShredding.enabled` で切り替えました。

### クエリ

クエリは6つです（VARIANT は `variant_get`、STRING は `get_json_object` で取り出します）。

| クエリ | 使うキー・条件 |
|---|---|
| 全行のキーで平均 | event_type ごとに price の平均を出す（下の A） |
| ↑をサブクエリで | 結果は同じで、SQL の書き方だけ変える（下の B） |
| 30%の行のキーで件数 | ref_channel で GROUP BY |
| 8%の行のキーで絞り込み | store_id = 1234 |
| 入れ子のキーで件数 | カート追加が、どの OS から何件あったかを数える（device の中の os を使う） |
| product_id の狭い範囲 | product_id BETWEEN 100 AND 109 |

1つ目と2つ目は、結果は同じで SQL の書き方だけが違います。列だけを読んでくれるかが、書き方で変わるかを見るためです（SQL は3章で載せます）。

AQE は止め、warm-up 1回のあと3回測った中央値を取りました。

## 3. Glue 6.0 の結果：シュレッディングしても STRUCT ほど速くならない

まずは Glue 6.0（3,000万行）で、4つのテーブルに同じクエリを流した結果です。

| クエリ（秒） | STRING | STRUCT | VARIANT | シュレッディング |
|---|---:|---:|---:|---:|
| 全行のキーで平均 | 5.76 | 0.88 | 3.92 | 3.53 |
| ↑をサブクエリで | 5.52 | 0.79 | 3.91 | 3.46 |
| 30%の行のキーで件数 | 4.37 | 0.58 | 3.68 | 2.74 |
| 8%の行のキーで絞り込み | 4.19 | 0.42 | 3.45 | 2.12 |
| 入れ子のキーで件数 | 4.23 | 0.48 | 3.62 | 2.24 |
| product_id の狭い範囲 | 7.36 | 0.44 | 4.85 | 4.20 |

シュレッディングで1.1〜1.6倍、STRING と比べると1.6〜2倍速くなりました。ただ、STRUCT と比べると4〜10倍遅いままです。

### 3-1. 何も設定しなくてもシュレッディングされる？

Iceberg の `write.parquet.shred-variants` は、既定では false（オフ）です。ところが Glue では、何も設定しなくても列ができていました。1ファイルのテーブルで試すと、true と何も設定しないときは6キーが列になり、false では0でした。false にすれば止まるので、Glue 6.0 は既定がオンになっているようです。AWS の言う「自動シュレッディング」はこれですね。汎用 S3 の Iceberg テーブルでも同じでした。

### 3-2. 列はあるのに、なぜ遅い？

Glue がどの列を読んだのかは、実行計画の ReadSchema でわかります。シュレッディングした列を使っていれば、price の列だけ（`struct<0:double>`）になるはずです。ところが Glue は、シュレッディングあり・なしのどちらも、6つのクエリすべてで `payload:variant`、つまり VARIANT を丸ごと読んでいました。B（サブクエリで取り出す）の書き方でも同じです。

では、読む範囲が同じなのに、なぜシュレッディングありの方が1.1〜1.6倍速かったのでしょうか？ファイルの大きさは、なし452MB、あり296MBでした。なしでは value のバイナリに「どのキーがどこにあるか」の情報が全行分入りますが、ありではよく出る13キーが専用の列に移って、その情報が要らなくなります。丸ごと読むにしても、読む量が3分の2で済んでいたと考えられます。

では、ファイルの作りが悪いのでしょうか？Glue が書いた Parquet を取ってきて、Spark 単体で、次の A と B を流してみました。

```sql
-- A: avg() の中で直接取り出す
SELECT event_type, avg(variant_get(payload, '$.price', 'double')) FROM t GROUP BY event_type;

-- B: サブクエリで取り出してから平均する
SELECT event_type, avg(v)
FROM (SELECT event_type, variant_get(payload, '$.price', 'double') AS v FROM t)
GROUP BY event_type;
```

```
A（avg() の中で直接取り出す） : payload:struct<0:variant>  ← VARIANT 全体
B（サブクエリで取り出す）     : payload:struct<0:double>   ← 切り出した列だけ
```

Spark なら、B（サブクエリで取り出す）の書き方で price の列だけを読めました。**ファイルは正しく作られています**。

### 3-3. Glue の設定のせい？Iceberg を入れた Spark でも試した

ただ、ここまでの比べ方では、Glue は Iceberg 経由で読み、Spark 単体は Iceberg を使わずに Parquet を直接読んでいます。これだと、Glue の初期設定のせいなのか、Iceberg を通すせいなのかがわかりません。

そこで、Glue 6.0 と同じバージョンの素の Spark 4.1.1 + Iceberg 1.11.0 を EC2 に立てて、同じデータ（200万行）とクエリを流しました。シュレッディングは、Glue と同じテーブルプロパティ `write.parquet.shred-variants` で切り替えています。

| B（サブクエリで取り出す）で読んだ列 | Iceberg なし | Iceberg あり |
|---|---|---|
| 素の Spark 4.1.1 | **price の列だけ** | VARIANT 全体 |
| Glue 6.0 | （試していない） | VARIANT 全体 |

Iceberg を入れると、素の Spark でも6つのクエリすべてで `payload:variant`、つまり VARIANT を丸ごと読んでいました。Glue と同じ挙動です。ファイルには12キーの列がちゃんとできていたので、シュレッディングはされています。

| クエリ（秒） | STRING | STRUCT | VARIANT | シュレッディング |
|---|---:|---:|---:|---:|
| 全行のキーで平均 | 2.04 | 0.40 | 1.59 | 4.45 |
| ↑をサブクエリで | 2.05 | 0.33 | 1.60 | 4.38 |
| 30%の行のキーで件数 | 1.77 | 0.32 | 1.34 | 4.18 |
| 8%の行のキーで絞り込み | 1.61 | 0.19 | 1.19 | 3.97 |
| 入れ子のキーで件数 | 1.78 | 0.28 | 1.28 | 4.12 |
| product_id の狭い範囲 | 3.06 | 0.17 | 1.81 | 4.75 |

※ 4章の Spark 単体とはマシンが違うので、秒数は比べず、同じ表の中の比率で見てください。

驚いたのは、シュレッディングすると**しないときより2.6〜3.3倍遅くなった**ことです。列を使わずに丸ごと読むうえに、分けた列から元の形を毎行組み立て直しているためと考えられます。4章で見る Spark 単体の A と同じことが、B を含むどの書き方でも起きています。

Glue と比べると、違いは2つありました。

| | 素の Spark 4.1.1 + Iceberg 1.11.0 | Glue 6.0 |
|---|---|---|
| 何も設定しないとき | シュレッディングしない（0キー） | シュレッディングする |
| シュレッディングすると | 2.6〜3.3倍遅くなる | 1.1〜1.6倍速くなる |

どちらも丸ごと読むのは同じですが、Glue は組み立て直しが速いようです。AWS 側で手が入っているのかもしれません（行数も環境も違うので、言えるのは比率までです）。

では、なぜ Iceberg を通すと列だけを読めないのでしょうか？Spark で VARIANT の中のキーだけを読む最適化（PushVariantIntoScan）は、もともと Spark 自身の Parquet の読み取り（DSv1）向けで、Iceberg が使う DSv2 では効きません。DSv2 でも効かせるには、Spark とデータソースの間の専用の API が要り、Spark 側で追加が進んでいます。Iceberg 1.11.0 がまだこれに対応していないことが原因だと考えています（Iceberg のコードまでは確かめていません）。

つまり、**列を使っていないのは Glue の設定のせいではなく、Iceberg 経由の読み取りがまだ対応していないから**です。

## 4. Spark 単体では速くなる、ただし書き方次第

Spark 単体（200万行）の結果です。

| クエリ（秒） | STRING | STRUCT | VARIANT | シュレッディング |
|---|---:|---:|---:|---:|
| 全行のキーで平均 | 5.25 | 0.44 | 1.55 | 2.50 |
| ↑をサブクエリで | 4.34 | 0.41 | 1.27 | 0.67 |
| 30%の行のキーで件数 | 3.49 | 0.35 | 0.83 | 0.60 |
| 8%の行のキーで絞り込み | 3.33 | 0.13 | 0.43 | 0.44 |
| 入れ子のキーで件数 | 3.30 | 0.38 | 0.76 | 0.64 |
| product_id の狭い範囲 | 5.61 | 0.11 | 1.01 | 0.46 |

Glue との比較は、環境ごとの比率で並べます。

| | Spark 単体 | Glue 6.0 |
|---|---|---|
| A（avg() の中で直接取り出す）で読んだ列 | VARIANT 全体 | VARIANT 全体 |
| B（サブクエリで取り出す）で読んだ列 | **price の列だけ** | VARIANT 全体 |
| シュレッディングありは、STRING の何倍速いか | 5〜12倍 | 1.6〜2倍 |
| シュレッディングありは、STRUCT の何倍遅いか | 1.6〜4倍 | 4〜10倍 |

※ Spark 単体は、サブクエリで取り出す書き方（B）での値です。

こちらはシュレッディングで STRUCT にかなり近づきました。ただ、1行目を見てください・・・

3-2 と同じ A と B を、シュレッディングなし・ありの両方に流すと、こうなりました。

| 書き方 | シュレッディングなし | シュレッディングあり | ありのときに読んだ列 |
|---|---:|---:|---|
| A（avg() の中で直接取り出す） | 1.55秒 | **2.50秒（遅くなった）** | VARIANT 全体 |
| B（サブクエリで取り出す） | 1.27秒 | **0.67秒（速くなった）** | price の列だけ |

A は、シュレッディングしたのに、しないときより遅くなりました。列を使わずに VARIANT を丸ごと読んだうえで、列から元の形を組み立て直していたためです。B は price の列だけを読めたので、速くなりました。Spark でシュレッディングを活かすには、B のように書く必要があります。

## 5. Parquet の中身を開いてみた！

Spark 単体で書いたファイルのフッターを開くと、price（117.1 のような値）は DOUBLE ではなく DECIMAL(18,1) の列になっていました。型の選び方は実装で違い、Glue は値に合わせて一番小さい型を選んでいました。

| キー | Spark 単体 | Glue 6.0 |
|---|---|---|
| product_id（0〜19,999） | int64 | int32 INTEGER(16) |
| price（100.0〜196.0） | DECIMAL(18,1) | DECIMAL(4,1) |

EC のデータで、キーの出現率ごとに、列になったかどうかを見ると次の通りです。

| キー | 出現率 | Spark 単体 | Glue 6.0 |
|---|---:|:-:|:-:|
| product_id、price、weight_kg | 100% | ○ | ○ |
| ref_channel、referrer_product_id、dwell_ms | 30% | ○ | ○ |
| search_type、view_source | 20% | ○ | ○ |
| coupon、device.app_ver、device.os | 10% | ○ | ○ |
| remove_reason | 10% | × | ○ |
| store_id | 8% | × | ○ |
| rating、points | 2% | × | × |
| **合計** | | **11キー** | **13キー** |

Parquet の列で数えると、キーごとに `value` と `typed_value` の2列ができるので、Glue では payload だけで29列です。

ファイルの大きさは、Glue では STRING が499MB、シュレッディングなしの VARIANT が452MB、シュレッディングありが296MB、STRUCT が281MB でした。シュレッディングすると、STRUCT とほぼ同じ大きさまで小さくなります。Spark 単体でも同じ傾向でした。

## 6. どのキーが列になる？

実験2では、20万行を1ファイルで書き、キーの出現率や先頭 N 行に無いキー、型が混ざるキーなどを変えて、どのキーが列になるかを見ました。

| 条件 | Spark 単体 | Glue 6.0 |
|---|---|---|
| 先頭の行の中での出現率 | 10%以上で列になる | 同じ |
| 最初の N 行にはなく、それ以降は全行にあるキー | N が 3,686 以下なら列になる | N が 90 以下なら列になる |
| int と string が7:3で混ざる | 列にならない | int の列になる |
| 0〜999の整数 | int64 | INTEGER(8) |
| 列になるキーの上限 | 149個 | 300個 |

このキーは、N が 3,687 でもファイル全体の98%の行にあり、出現率は10%を大きく超えています。それでも列にならないのは、エンジンがファイル全体ではなく、先頭の一部の行だけを見て判断しているからです。

出現率の閾値はどちらも10%で、違ったのは判定に使う行数です。Spark 単体は先頭4,096行を見て、その10%（410行）以上にあるキーを列にします。キーのない行が3,686行までなら、残りの410行にキーがあるので列になり、3,687行になると409行に減るので列になりません。Glue は同じ考え方で N=90 と100の間で結果が変わったので、判定に使っているのは**先頭の約100行だけ**です。

0〜999の値が INTEGER(8)（-128〜127）になったのも、先頭の小さい値だけで型を決めたからでしょう。EC のデータでは、全体で8%の store_id が Glue でだけ列になりました。全体では10%未満でも、Glue が見ている先頭約100行の中では10%以上あったのだと考えられます（先頭100行の中身までは確かめていません）。

## 7. まとめ

**VARIANT とシュレッディングのよいところ**

- **スキーマを決めずに入れられて、STRING より速い**：シュレッディングなしでも、STRING より1.2〜1.5倍（Glue）、3〜8倍（Spark 単体）速く読めた
- **ファイルが STRUCT 並みに小さくなる**：シュレッディングで 452MB → 296MB（STRUCT は281MB）
- **読む側が対応していれば STRUCT に近い速さになる**：Spark 単体では、サブクエリで取り出す書き方にすると、STRING の5〜12倍速くなった

**ただし、Iceberg 経由ではまだ活かしきれない**

- **Glue は何も設定しなくてもシュレッディングする**が、**読むときにその列を使わない**。速くなるのはファイルが小さくなった分（1.1〜1.6倍）だけで、STRUCT の4〜10倍遅いまま
- **原因はファイルでも Glue の設定でもなく、Iceberg 経由の読み取り**：Iceberg を入れた素の Spark 4.1.1 でも VARIANT を丸ごと読み、シュレッディングすると2.6〜3.3倍遅くなった。Iceberg を入れない Spark なら、price の列だけを読める
- **列にするキーは、ファイルの先頭の行だけで決まる**：Glue は約100行、Spark 単体は4,096行。全体では出現率が高いキーでも、列にならないことがある

キーがよく変わるデータを手軽に入れたいなら、VARIANT は STRING より確実によい選択です。一方で、よく絞り込むキーが決まっているなら、今の Glue（Iceberg）では普通の列にしておく方が速いです。

## 参考

- [Iceberg v3の新機能を徹底検証！Deletion Vectors・Row Lineage・Glue MVを試してみた - Qiita](https://qiita.com/dcm_ozawa/items/2de069edab27eb961b1f)
- [AWS Glue 6.0 delivers 30% price reduction and Iceberg v3 support](https://aws.amazon.com/about-aws/whats-new/2026/08/aws-glue-6-0-price-reduction-iceberg-v3/)
- [Amazon S3 Tables now support the Variant data type for Apache Iceberg V3](https://aws.amazon.com/about-aws/whats-new/2026/07/amazon-s3-tables-variant-iceberg-v3/)
- [Beyond JSON blobs: Implementing the VARIANT data type in Apache Iceberg V3 - AWS Big Data Blog](https://aws.amazon.com/blogs/big-data/beyond-json-blobs-implementing-the-variant-data-type-in-apache-iceberg-v3/)
- [Configuration - Apache Iceberg](https://iceberg.apache.org/docs/latest/configuration/)
- [Support writing shredded variant in Iceberg-Spark - apache/iceberg #14297](https://github.com/apache/iceberg/pull/14297)
- [[SPARK-53659] Infer Variant shredding schema when writing to Parquet - apache/spark #52406](https://github.com/apache/spark/pull/52406)
- [Variant Shredding - Apache Parquet](https://parquet.apache.org/docs/file-format/types/variantshredding/)
- [[SPARK-53880] Fix DSv2 in PushVariantIntoScan - apache/spark #52578](https://github.com/apache/spark/pull/52578)
- [Semi-Structured Data in Apache Iceberg: Meet the Variant Type - Apache Iceberg](https://iceberg.apache.org/blog/variant-in-apache-iceberg/)
- [Migrating AWS Glue for Spark jobs to AWS Glue version 6.0](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-60.html)
