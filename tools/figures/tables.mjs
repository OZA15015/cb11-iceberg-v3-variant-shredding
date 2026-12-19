import { Sketch, C } from './lib.mjs';

const s = new Sketch(2000, 1400, 23, true);

// 元のイベント（1 行）
s.text(1000, 50, '書き込む前のデータ（1 行の例）', { size: 32, color: C.gray });
const cols = [['event_id', 300], ['event_ts', 320], ['event_type', 330], ['payload（JSON 文字列）', 650]];
let x = 200;
for (const [name, w] of cols) {
  s.rect(x, 85, w, 90, name.startsWith('payload') ? { fill: C.pblue } : {});
  s.text(x + w / 2, 130, name, { size: 32 });
  x += w;
}
s.text(1475, 215, '{"product_id":10266, "price":117.1, "ref_channel":"search", …}', { size: 24, color: C.gray });
s.text(1880, 325, 'イベントの種類ごとにキーが違う', { size: 28, color: C.red, anchor: 'end' });

// 4 通りに書く
s.arrow(700, 200, 700, 345);
s.text(730, 280, '同じデータを、payload 列の型だけ変えて 4 つのテーブルに書く', { size: 30, color: C.ink, anchor: 'start' });

// S3 Tables の枠
s.rect(30, 370, 1940, 1000, { strokeLineDash: [14, 12], strokeWidth: 2.5, stroke: C.gray, roughness: 0.8 });
s.text(60, 405, '4 つのテーブル（Glue は S3 Tables、Spark 単体は Parquet ファイル）', { size: 28, color: C.gray, anchor: 'start' });
s.text(1940, 405, 'どれも event_id / event_ts / event_type ＋ payload の 4 列', { size: 26, color: C.gray, anchor: 'end' });

const W = 440, X = [60, 535, 1010, 1485], Y = 440, H = 900;
const head = (i, name, type, sub) => {
  s.rect(X[i], Y, W, H);
  s.rect(X[i], Y, W, sub ? 150 : 120);
  s.text(X[i] + W / 2, Y + 40, name, { size: 36 });
  s.text(X[i] + W / 2, Y + 86, type, { size: 28, color: C.ink });
  if (sub) s.text(X[i] + W / 2, Y + 124, sub, { size: 24, color: C.gray });
};
const cell = (i, y, h, label, o = {}) => {
  s.rect(X[i] + 25, y, W - 50, h, o.fill ? { fill: o.fill } : {});
  if (label) s.text(X[i] + W / 2, y + h / 2, label, { size: o.size ?? 28 });
};
const list = (i, y0, items, step = 40, size = 26, color = C.ink) =>
  items.forEach((t, k) => s.text(X[i] + W / 2, y0 + k * step, t, { size, color }));

// 1. STRING
head(0, 'e1_string', 'payload：STRING');
cell(0, Y + 160, 140, '');
s.text(X[0] + W / 2, Y + 210, '{"product_id":10266,', { size: 24 });
s.text(X[0] + W / 2, Y + 250, ' "price":117.1, … }', { size: 24 });
s.text(X[0] + W / 2, Y + 340, 'JSON の文字列が 1 本', { size: 28, color: C.gray });
s.text(X[0] + W / 2, Y + 830, '読むたびに解析し直す', { size: 30, color: C.red });

// 2. STRUCT
head(1, 'e1_struct', 'payload：STRUCT');
list(1, Y + 160, ['product_id', 'price', 'weight_kg', 'referrer_product_id', 'ref_channel', 'dwell_ms',
  'search_type', 'view_source', 'coupon', 'device {app_ver, os}', 'remove_reason', 'store_id', 'rating', 'points']);
s.text(X[1] + W / 2, Y + 780, '14 キーを先に全部定義', { size: 28, color: C.gray });
s.text(X[1] + W / 2, Y + 830, '使わないキーは null', { size: 30, color: C.red });

// 3. VARIANT
head(2, 'e1_variant', 'payload：VARIANT', 'シュレッディングなし');
cell(2, Y + 190, 110, 'metadata');
s.text(X[2] + W / 2, Y + 325, 'キー名の辞書', { size: 26, color: C.gray });
cell(2, Y + 360, 200, 'value');
s.text(X[2] + W / 2, Y + 590, '型つきのバイナリ（全キー）', { size: 26, color: C.gray });
s.text(X[2] + W / 2, Y + 830, 'キーを探しながら読む', { size: 30, color: C.red });

// 4. VARIANT + シュレッディング
head(3, 'e1_variant_shred', 'payload：VARIANT', 'シュレッディングあり');
cell(3, Y + 170, 70, 'metadata', { size: 26 });
cell(3, Y + 255, 70, 'value（残り）', { size: 26 });
s.text(X[3] + W / 2, Y + 350, '出現率の低いキー（rating, points など）', { size: 22, color: C.gray });
s.rect(X[3] + 25, Y + 380, W - 50, 425, { fill: C.pyellow });
s.text(X[3] + W / 2, Y + 410, 'typed_value', { size: 28 });
list(3, Y + 450, ['product_id', 'price', 'weight_kg', 'referrer_product_id', 'ref_channel', 'dwell_ms',
  'search_type', 'view_source', 'coupon', 'device.app_ver / os'], 36, 25);
s.text(X[3] + W / 2, Y + 840, 'よく出るキーは自動で列に', { size: 30, color: C.red });
s.text(X[3] + W / 2, Y + 880, '（Spark 単体の例。Glue は store_id なども列に）', { size: 21, color: C.gray });



s.save('tables.png');
console.log('ok');
