import { Sketch, C } from './lib.mjs';

const s = new Sketch(2000, 1230, 11, true);

// AWS 側の枠（CDK で作るもの）
s.rect(430, 50, 1530, 840, { strokeLineDash: [14, 12], strokeWidth: 2.5, stroke: C.gray, roughness: 0.8 });
s.text(460, 92, 'CDK で作るもの（スタック 1 つ・L1 のみ）', { size: 30, color: C.gray, anchor: 'start' });

// EC2
s.rect(50, 330, 300, 170);
s.text(200, 385, 'EC2', { size: 46 });
s.text(200, 445, 'cdk deploy / run.sh', { size: 30, color: C.gray });

// S3 バケット
s.rect(500, 150, 380, 200);
s.text(690, 200, 'S3 バケット', { size: 40 });
s.text(690, 258, 'cb11-lake-…', { size: 30, color: C.gray });
s.text(690, 305, 'scripts/  results/', { size: 30, color: C.gray });

// Glue ジョブ
s.rect(1010, 150, 460, 270, { fill: C.pyellow });
s.text(1240, 205, 'Glue 6.0 ジョブ', { size: 42 });
s.text(1240, 285, 'cb11-layouts（実験1）', { size: 32 });
s.text(1240, 350, 'cb11-rules（実験2）', { size: 32 });

// ジョブの中でやること
s.text(1520, 175, 'ジョブの中でやること', { size: 30, color: C.gray, anchor: 'start' });
['1. データを作る', '2. テーブルに書く', '3. Parquet を開く', '4. クエリを測る'].forEach((t, i) =>
  s.text(1530, 235 + i * 52, t, { size: 32, anchor: 'start' }));

// S3 Tables
s.rect(1010, 620, 460, 210, { fill: C.pgreen });
s.text(1240, 672, 'S3 Tables', { size: 42 });
s.text(1240, 735, 'Iceberg v3 テーブル', { size: 32 });
s.text(1240, 790, 'cb11-tables / cb11_ns', { size: 28, color: C.ink });

// Lake Formation
s.rect(500, 650, 380, 150);
s.text(690, 700, 'Lake Formation', { size: 38 });
s.text(690, 757, 'テーブルの権限', { size: 30, color: C.gray });

// 矢印
s.arrow(350, 370, 495, 260);                    // EC2 → S3
s.text(300, 300, 'スクリプト', { size: 26, color: C.gray });
s.arrow(350, 460, 1005, 400);                   // EC2 → Glue
s.text(640, 475, 'ジョブを開始', { size: 28, color: C.gray });
s.arrow(880, 210, 1005, 210);                   // S3 → Glue
s.arrow(1005, 300, 885, 300);                   // Glue → S3（結果）
s.text(945, 340, '結果JSON', { size: 24, color: C.gray });
s.arrow(1240, 425, 1240, 612);                  // Glue → S3 Tables
s.text(1270, 495, '作成・書き込み・クエリ', { size: 28, color: C.gray, anchor: 'start' });
s.text(1270, 540, '（Iceberg REST 経由）', { size: 26, color: C.gray, anchor: 'start' });
s.arrow(885, 725, 1003, 725, { strokeLineDash: [10, 10] }); // LF → S3 Tables
s.text(945, 765, '許可', { size: 26, color: C.gray });

// 手元
s.rect(60, 990, 560, 180, { fill: C.pblue });
s.text(340, 1048, 'Spark 単体（4.1.1）', { size: 40 });
s.text(340, 1110, '（Iceberg なし）', { size: 30, color: C.ink });
s.arrow(625, 1080, 800, 1080);
s.rect(810, 1015, 360, 130);
s.text(990, 1080, 'Parquet ファイル', { size: 36 });

// メモ（赤）
s.curve([[1190, 1080], [1250, 1050], [1310, 1052]], { stroke: C.red, strokeWidth: 2.5 });
s.text(1320, 1050, 'Glue と同じコードで動く', { size: 32, color: C.red, anchor: 'start' });
s.text(1320, 1100, 'Glue は3,000万行、Spark 単体は200万行', { size: 32, color: C.red, anchor: 'start' });

s.save('overview.png');
console.log('ok');
