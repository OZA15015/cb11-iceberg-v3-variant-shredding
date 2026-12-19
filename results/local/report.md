<!-- results/local/art11/rules/20261213T112649Z.json -->
### 実験2: どのキーが切り出されるか（local:spark-parquet、Spark 4.1.1）

#### 出現率

| キー | 切り出し | typed_value の型 | 読み戻し |
|---|:-:|---|:-:|
| f001（1% の行） | × | – | 一致 |
| f005（5% の行） | × | – | 一致 |
| f009（9% の行） | × | – | 一致 |
| f010（10% の行） | ○ | int64 | 一致 |
| f011（11% の行） | ○ | int64 | 一致 |
| f020（20% の行） | ○ | int64 | 一致 |
| f050（50% の行） | ○ | int64 | 一致 |
| f100（100% の行） | ○ | int64 | 一致 |

#### 型が混ざるキー

| キー | 切り出し | typed_value の型 | 読み戻し |
|---|:-:|---|:-:|
| int_str_70_30 | × | – | 一致 |
| int_str_50_50 | × | – | 一致 |
| int_dbl_60_40 | ○ | int64 DECIMAL(18,1) | 一致 |
| int_dbl_40_60 | ○ | int64 DECIMAL(18,1) | 一致 |
| bool | ○ | boolean | 一致 |

#### 小数・数値の表記

| キー | 切り出し | typed_value の型 | 読み戻し |
|---|:-:|---|:-:|
| dec_scale1 | ○ | int64 DECIMAL(18,1) | 一致 |
| dec_scale_mixed | ○ | int64 DECIMAL(18,2) | 一致 |
| dec_trailing_zero | ○ | int64 DECIMAL(18,1) | 一致 |
| exp_notation | ○ | double | 一致 |

#### 入れ子・配列

| キー | 切り出し | typed_value の型 | 読み戻し |
|---|:-:|---|:-:|
| device.app_ver | ○ | int64 | 一致 |
| device.os | ○ | binary STRING | 一致 |
| arr | ○ | int64 | 一致 |
| deep.a.b.c | ○ | int64 | 一致 |
| device_sometimes.app_ver | ○ | int64 | 一致 |

#### 先頭 N 行に無いキー（late）は切り出されるか

| N（200,000 行中） | 切り出し |
|---:|:-:|
| 1,000 | ○ |
| 3,686 | ○ |
| 3,687 | × |
| 10,000 | × |
| 50,000 | × |
| 100,000 | × |

#### キーの数: 400 種類のキー → 切り出されたのは 149 種類

#### 設定ごとの違い（r_freq と同じデータ）

| テーブル | シュレッディングの設定 | 切り出されたキーの数 | payload のサイズ(MB) |
|---|---|---:|---:|
| r_freq | true | 6 | 0.1 |
| r_default | （付けない） | 6 | 0.1 |
| r_off | false | 0 | 0.0 |

<!-- results/local/art11/layouts/20261213T113413Z.json -->
### 実験1: 4 通りの持ち方（local:spark-parquet、Spark 4.1.1、2,000,000 行）

| テーブル | ファイル数 | サイズ(MB) | STRING 比 | 切り出されたキー | 書き込み(秒) |
|---|---:|---:|---:|---|---:|
| STRING | 8 | 66.4 | 1.00 | （なし） | 9.3 |
| STRUCT | 8 | 35.6 | 0.54 | （なし） | 14.1 |
| VARIANT | 8 | 50.8 | 0.77 | （なし） | 8.0 |
| VARIANT+シュレッディング | 8 | 32.9 | 0.50 | coupon, device.app_ver, device.os, dwell_ms, price, product_id, ref_channel, referrer_product_id, search_type, view_source, weight_kg | 11.5 |
| VARIANT（設定なし） | 8 | 32.9 | 0.50 | coupon, device.app_ver, device.os, dwell_ms, price, product_id, ref_channel, referrer_product_id, search_type, view_source, weight_kg | 9.6 |
| VARIANT+シュレッディング+product_idで並べ替え | 8 | 40.1 | 0.60 | coupon, device.app_ver, device.os, dwell_ms, price, product_id, ref_channel, referrer_product_id, remove_reason, search_type, view_source, weight_kg | 22.0 |

#### VARIANT+シュレッディングの payload の中身（先頭 3 ファイル）

| Parquet の列 | 型 | サイズ(MB) | 割合 | 最小・最大の統計 |
|---|---|---:|---:|---|
| `payload.typed_value.product_id.typed_value` | int64 | 1.6 | 24.2% | あり |
| `payload.typed_value.referrer_product_id.typed_value` | int64 | 1.0 | 15.9% | あり |
| `payload.typed_value.price.typed_value` | int64 DECIMAL(18,1) | 0.9 | 14.0% | あり |
| `payload.typed_value.weight_kg.typed_value` | int64 DECIMAL(18,1) | 0.8 | 12.6% | あり |
| `payload.value` | binary | 0.6 | 9.3% | あり |
| `payload.typed_value.dwell_ms.typed_value` | int64 | 0.4 | 6.1% | あり |
| `payload.metadata` | binary | 0.3 | 4.2% | あり |
| `payload.typed_value.ref_channel.typed_value` | binary STRING | 0.2 | 3.6% | あり |
| `payload.typed_value.search_type.typed_value` | binary STRING | 0.2 | 3.1% | あり |
| `payload.typed_value.view_source.typed_value` | binary STRING | 0.2 | 3.1% | あり |
| `payload.typed_value.device.typed_value.app_ver.typed_value` | int64 | 0.1 | 0.9% | あり |
| `payload.typed_value.device.typed_value.os.typed_value` | binary STRING | 0.1 | 0.8% | あり |
| `payload.typed_value.coupon.typed_value` | binary STRING | 0.0 | 0.7% | あり |
| `payload.typed_value.device.typed_value.app_ver.value` | binary | 0.0 | 0.7% | なし |
| `payload.typed_value.device.typed_value.os.value` | binary | 0.0 | 0.7% | なし |
| `payload.typed_value.dwell_ms.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.price.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.product_id.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.ref_channel.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.referrer_product_id.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.search_type.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.view_source.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.weight_kg.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.coupon.value` | binary | 0.0 | 0.0% | なし |
| `payload.typed_value.device.value` | binary | 0.0 | 0.0% | なし |

#### クエリの時間（秒、中央値）

| クエリ | STRING | STRUCT | VARIANT | VARIANT+シュレッディング | VARIANT（設定なし） | VARIANT+シュレッディング+product_idで並べ替え |
|---|---:|---:|---:|---:|---:|---:|
| q1_common: 全行にあるキー（price）でイベント種類ごとの平均 | 5.25 | 0.44 | 1.55 | 2.50 | 2.26 | 2.18 |
| q1s_common_subquery: q1 と同じ集計を、サブクエリで先にキーを取り出してから行う | 4.34 | 0.41 | 1.27 | 0.67 | 0.63 | 0.54 |
| q2_30pct: 30% の行にあるキー（ref_channel）で件数 | 3.49 | 0.35 | 0.83 | 0.60 | 0.60 | 0.58 |
| q3_8pct: 8% の行にしかないキー（store_id）で絞り込み | 3.33 | 0.13 | 0.43 | 0.44 | 0.51 | 0.36 |
| q4_nested: 入れ子のキー（device.os）で件数 | 3.30 | 0.38 | 0.76 | 0.64 | 0.58 | 0.55 |
| q5_selective: 全行にあるキー（product_id）の狭い範囲で絞り込み | 5.61 | 0.11 | 1.01 | 0.46 | 0.41 | 0.31 |
| q6_full: payload 全体を文字列に戻す | 0.87 | 1.40 | 7.04 | 7.77 | 7.80 | 8.12 |

#### VARIANT+シュレッディングで、スキャンが実際に読んだ列

| クエリ | スキャンが返す列の型 |
|---|---|
| q1_common | `struct<event_type:string,payload:struct<0:variant>>` |
| q1s_common_subquery | `struct<event_type:string,payload:struct<0:double>>` |
| q2_30pct | `struct<payload:struct<0:string>>` |
| q3_8pct | `struct<payload:struct<0:int>>` |
| q4_nested | `struct<payload:struct<0:string>>` |
| q5_selective | `struct<payload:struct<0:int>>` |
| q6_full | `struct<payload:struct<0:variant>>` |

#### q5（product_id の狭い範囲）で読んだファイル

| テーブル | 読んだファイル | 読み飛ばしたファイル |
|---|---:|---:|
| STRING | 8 | – |
| STRUCT | 8 | – |
| VARIANT | 8 | – |
| VARIANT+シュレッディング | 8 | – |
| VARIANT（設定なし） | 8 | – |
| VARIANT+シュレッディング+product_idで並べ替え | 8 | – |

結果の一致: 不一致あり → q6_full（q6 は VARIANT がキーの順序と数値の表記を変えるため一致しない）

元の JSON と `to_json(parse_json(js))` が一字一句同じだった行: 0 / 100,000

```
元   : {"product_id":17006,"price":169.5,"weight_kg":21.7,"search_type":"voice"}
VARIANT: {"price":169.5,"product_id":17006,"search_type":"voice","weight_kg":21.7}
```

