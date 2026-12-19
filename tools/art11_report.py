"""
結果の JSON から、記事に貼る Markdown の表を作る（数字を手で書き写さないため）

python tools/art11_report.py results/local   # 手元（Spark 単体）の結果
python tools/art11_report.py results/aws     # Glue 6.0 の結果（./scripts/run.sh で取ってきたもの）
"""
import glob
import json
import os
import sys

LAYOUT_ORDER = ["e1_string", "e1_struct", "e1_variant", "e1_variant_shred", "e1_variant_default", "e1_variant_sorted"]
LAYOUT_LABEL = {
    "e1_string": "STRING", "e1_struct": "STRUCT", "e1_variant": "VARIANT", "e1_variant_shred": "VARIANT+シュレッディング",
    "e1_variant_default": "VARIANT（設定なし）", "e1_variant_sorted": "VARIANT+シュレッディング+product_idで並べ替え",
}


def latest(base, kind):
    files = sorted(glob.glob(os.path.join(base, "**", kind, "*.json"), recursive=True))
    if not files:
        return None, None
    with open(files[-1], encoding="utf-8") as f:
        return files[-1], json.load(f)["results"]


def mb(b):
    return f"{b / 1024 / 1024:,.1f}"


def scan_files(q):
    """実行計画のスキャン指標から、読んだファイル数・読み飛ばしたファイル数を拾う（Iceberg / Parquet で名前が違う）"""
    for s in q.get("scan", []):
        m = s.get("metrics", {})
        if "resultDataFiles" in m or "skippedDataFiles" in m:
            return m.get("resultDataFiles"), m.get("skippedDataFiles")
        if "numFiles" in m:
            return m.get("numFiles"), None
    return None, None


def layouts_report(d):
    out = [f"### 実験1: 4 通りの持ち方（{d['engine']}、Spark {d['spark_version']}、{d['rows']:,} 行）", ""]
    tables = [t for t in LAYOUT_ORDER if t in d["tables"]]
    out += ["| テーブル | ファイル数 | サイズ(MB) | STRING 比 | 切り出されたキー | 書き込み(秒) |", "|---|---:|---:|---:|---|---:|"]
    base = d["tables"].get("e1_string", {}).get("bytes")
    for t in tables:
        i = d["tables"][t]
        if "error" in i:
            out.append(f"| {LAYOUT_LABEL[t]} | – | – | – | エラー: {i['error'][:120]} | – |")
            continue
        sf = i.get("parquet", {}).get("shredded_fields", [])
        ratio = f"{i['bytes'] / base:.2f}" if base else "–"
        out.append(f"| {LAYOUT_LABEL[t]} | {i['files']} | {mb(i['bytes'])} | {ratio} | {', '.join(sf) if sf else '（なし）'} | {i.get('write_seconds')} |")
    out.append("")

    # 列ごとのサイズ（シュレッディングした VARIANT の中身）
    shred = d["tables"].get("e1_variant_shred", {})
    if "parquet" in shred:
        p = shred["parquet"]
        out += [f"#### VARIANT+シュレッディングの payload の中身（先頭 {len(p['files_inspected'])} ファイル）", "",
                "| Parquet の列 | 型 | サイズ(MB) | 割合 | 最小・最大の統計 |", "|---|---|---:|---:|---|"]
        for path, c in sorted(p["columns"].items(), key=lambda kv: -kv[1]["bytes"]):
            typ = c["type"] + (f" {c['logical']}" if c["logical"] else "")
            out.append(f"| `{path}` | {typ} | {mb(c['bytes'])} | {c['share_pct']}% | {'あり' if c['has_min_max'] else 'なし'} |")
        out.append("")

    # クエリの時間
    qs = {}
    for q in d["queries"]:
        qs.setdefault(q["query"], {})[q["table"]] = q
    out += ["#### クエリの時間（秒、中央値）", "",
            "| クエリ | " + " | ".join(LAYOUT_LABEL[t] for t in tables) + " |", "|---|" + "---:|" * len(tables)]
    for qname, per in qs.items():
        desc = next(iter(per.values())).get("desc", qname)
        cells = []
        for t in tables:
            q = per.get(t)
            cells.append("–" if q is None else ("エラー" if "error" in q else f"{q['median']:.2f}"))
        out.append(f"| {qname}: {desc} | " + " | ".join(cells) + " |")
    out.append("")

    # 読んだ列（VARIANT の中のキーだけを読めているか）
    out += ["#### VARIANT+シュレッディングで、スキャンが実際に読んだ列", "", "| クエリ | スキャンが返す列の型 |", "|---|---|"]
    for qname, per in qs.items():
        q = per.get("e1_variant_shred")
        if q and "error" not in q:
            rs = q.get("read_schema") or "（取れなかった。scan を参照）"
            out.append(f"| {qname} | `{rs}` |")
    out.append("")

    # 読んだファイル数（読み飛ばしが効いたか）
    out += ["#### q5（product_id の狭い範囲）で読んだファイル", "", "| テーブル | 読んだファイル | 読み飛ばしたファイル |", "|---|---:|---:|"]
    for t in tables:
        q = qs.get("q5_selective", {}).get(t)
        if q and "error" not in q:
            r, s = scan_files(q)
            out.append(f"| {LAYOUT_LABEL[t]} | {r if r is not None else '–'} | {s if s is not None else '–'} |")
    out.append("")

    chk = d.get("result_check", {})
    bad = [k for k, v in chk.items() if not v["same_result"]]
    out.append(f"結果の一致: {'すべて一致' if not bad else '不一致あり → ' + ', '.join(bad) + '（q6 は VARIANT がキーの順序と数値の表記を変えるため一致しない）'}")
    rt = d.get("roundtrip")
    if rt:
        out.append("")
        out.append(f"元の JSON と `to_json(parse_json(js))` が一字一句同じだった行: {rt['identical_rows']:,} / {rt['sample_rows']:,}")
        for ex in rt["examples"][:1]:
            out += ["", "```", f"元   : {ex['js']}", f"VARIANT: {ex['v']}", "```"]
    out.append("")
    return out


def rules_report(d):
    ex = d["experiments"]
    out = [f"### 実験2: どのキーが切り出されるか（{d['engine']}、Spark {d['spark_version']}）", ""]

    def row(name, keys, label_fn=lambda k: k):
        e = ex.get(name)
        if not e:
            return []
        if "error" in e:
            return [f"| {name} | エラー: {e['error'][:200]} | | |"]
        tv = e.get("typed_value_types", {})
        return [f"| {label_fn(k)} | {'○' if k in tv else '×'} | {tv.get(k, '–')} | {'一致' if e.get('readback', {}).get(k, {}).get('match', True) else '不一致'} |" for k in keys]

    hdr = ["| キー | 切り出し | typed_value の型 | 読み戻し |", "|---|:-:|---|:-:|"]
    if "r_freq" in ex:
        out += ["#### 出現率", ""] + hdr + row("r_freq", [k for k in sorted(ex["r_freq"].get("readback", {}))], lambda k: f"{k}（{int(k[1:])}% の行）") + [""]
    for name, title in [("r_types", "型が混ざるキー"), ("r_decimal", "小数・数値の表記"), ("r_nested", "入れ子・配列")]:
        if name in ex:
            out += [f"#### {title}", ""] + hdr + row(name, list(ex[name].get("readback", {}))) + [""]
    orders = sorted((int(k.split("_p")[1]), k) for k in ex if k.startswith("r_order_p"))
    if orders:
        out += ["#### 先頭 N 行に無いキー（late）は切り出されるか", "", f"| N（{ex[orders[0][1]]['rows']:,} 行中） | 切り出し |", "|---:|:-:|"]
        for n, k in orders:
            e = ex[k]
            out.append(f"| {n:,} | {'エラー' if 'error' in e else ('○' if 'late' in e.get('typed_value_types', {}) else '×')} |")
        out.append("")
    if "r_width" in ex and "error" not in ex["r_width"]:
        out.append(f"#### キーの数: 400 種類のキー → 切り出されたのは {len(ex['r_width']['shredded_fields'])} 種類")
        out.append("")
    out += ["#### 設定ごとの違い（r_freq と同じデータ）", "", "| テーブル | シュレッディングの設定 | 切り出されたキーの数 | payload のサイズ(MB) |", "|---|---|---:|---:|"]
    for name in ["r_freq", "r_default", "r_off"]:
        e = ex.get(name)
        if e and "error" not in e:
            prop = {True: "true", False: "false", None: "（付けない）"}[e["shred_prop"]]
            out.append(f"| {name} | {prop} | {len(e['shredded_fields'])} | {mb(e['payload_bytes'])} |")
    out.append("")
    return out


def main():
    base = sys.argv[1] if len(sys.argv) > 1 else "results/local"
    lines = []
    f2, rules = latest(base, "rules")
    if rules:
        lines += [f"<!-- {f2} -->"] + rules_report(rules)
    f1, lay = latest(base, "layouts")
    if lay:
        lines += [f"<!-- {f1} -->"] + layouts_report(lay)
    if not lines:
        print(f"no results under {base}")
        return
    text = "\n".join(lines)
    dst = os.path.join(base, "report.md")
    with open(dst, "w", encoding="utf-8") as f:
        f.write(text + "\n")
    print(text)
    print(f"\n-> {dst}")


if __name__ == "__main__":
    main()
