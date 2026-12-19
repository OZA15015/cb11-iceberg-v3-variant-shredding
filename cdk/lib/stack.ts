import { Stack, StackProps } from 'aws-cdk-lib';
import { Construct } from 'constructs';
import { LabBase } from './base';
import { glueJob, tagArticle } from './l1-helpers';

export interface Art11Props extends StackProps {
  /** この記事のリソース名の接頭辞（既定: cb11） */
  readonly prefix: string;
  /** 実験1の行数（-c rows=... で上書き） */
  readonly rows: string;
  /** 実験1のワーカー数（-c workers=... で上書き） */
  readonly workers: number;
}

/**
 * 記事11: Iceberg v3 の VARIANT をシュレッディングすると、読み取りはどこまで速くなるのか
 *  - cb11-layouts: 同じ JSON を STRING / STRUCT / VARIANT / VARIANT+シュレッディングで持って比べる（Glue 6.0）
 *  - cb11-rules  : どのキーが、どの型で切り出されるかを 1 ファイルずつ調べる（Glue 6.0）
 * どちらも書き込み先は既定で S3 Tables。--CATALOG glue_catalog で Glue Data Catalog（汎用 S3）にも書ける。
 */
export class Art11VariantStack extends Stack {
  constructor(scope: Construct, id: string, props: Art11Props) {
    super(scope, id, props);
    const art = '11-variant';
    const c = new LabBase(this, 'Base', { prefix: props.prefix, article: art }).refs;
    tagArticle(this, art);

    glueJob(this, 'Layouts', {
      name: 'layouts', script: 'art11_layouts.py', common: c, article: art,
      numberOfWorkers: props.workers, timeoutMinutes: 180,
      args: { '--ROWS': props.rows, '--PARTITIONS': '64', '--CATALOG': 's3t', '--REPEAT': '3' },
    });

    glueJob(this, 'Rules', {
      name: 'rules', script: 'art11_rules.py', common: c, article: art,
      numberOfWorkers: 2, timeoutMinutes: 60,
      args: { '--CATALOG': 's3t' },
    });
  }
}
