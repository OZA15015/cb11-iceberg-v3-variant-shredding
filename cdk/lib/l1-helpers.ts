import { CfnResource, CfnTag, Stack, Tags } from 'aws-cdk-lib';
import * as glue from 'aws-cdk-lib/aws-glue';
import { Construct } from 'constructs';

/**
 * この記事の土台（LabBase）が作ったリソースの受け渡し値。
 * L1 だけで組むため、Bucket や Role は「名前/ARN の文字列」で受け渡す。
 */
export interface CommonRefs {
  readonly prefix: string;
  readonly bucketName: string;
  readonly bucketArn: string;
  readonly glueRoleArn: string;
  readonly glueRoleName: string;
  readonly databaseName: string;
  readonly tableBucketArn: string;
  readonly tableBucketName: string;
  readonly s3tNamespace: string;
  /** 依存関係を張るための L1 リソース（同じスタック内） */
  readonly dbResource: CfnResource;
  readonly nsResource: CfnResource;
}

export interface GlueJobOptions {
  /** ジョブ名（prefix は自動付与） */
  readonly name: string;
  /** glue/ 配下のスクリプト名（scripts/upload_assets.sh で S3 に置く） */
  readonly script: string;
  readonly common: CommonRefs;
  readonly glueVersion?: string;
  readonly workerType?: string;
  readonly numberOfWorkers?: number;
  readonly timeoutMinutes?: number;
  readonly args?: Record<string, string>;
  readonly article: string;
}

/** 共通ライブラリ（--extra-py-files で配る） */
const LIBS = ['cblib.py', 'variantlab.py'];

/** 検証用 Glue ジョブ（L1: CfnJob）を作る */
export function glueJob(scope: Construct, id: string, o: GlueJobOptions): glue.CfnJob {
  const c = o.common;
  const stack = Stack.of(scope);
  return new glue.CfnJob(scope, id, {
    name: `${c.prefix}-${o.name}`,
    role: c.glueRoleArn,
    glueVersion: o.glueVersion ?? '6.0',
    workerType: o.workerType ?? 'G.1X',
    numberOfWorkers: o.numberOfWorkers ?? 2,
    timeout: o.timeoutMinutes ?? 60,
    maxRetries: 0,
    executionProperty: { maxConcurrentRuns: 1 },
    command: { name: 'glueetl', pythonVersion: '3', scriptLocation: `s3://${c.bucketName}/scripts/${o.script}` },
    defaultArguments: {
      '--job-language': 'python',
      '--datalake-formats': 'iceberg',
      '--extra-py-files': LIBS.map((f) => `s3://${c.bucketName}/scripts/${f}`).join(','),
      '--enable-metrics': 'true',
      '--enable-observability-metrics': 'true',
      '--enable-continuous-cloudwatch-log': 'true',
      '--enable-spark-ui': 'true',
      '--spark-event-logs-path': `s3://${c.bucketName}/sparkui/${o.name}/`,
      '--TempDir': `s3://${c.bucketName}/tmp/`,
      '--BUCKET': c.bucketName,
      '--GLUE_DB': c.databaseName,
      '--TABLE_BUCKET_ARN': c.tableBucketArn,
      '--S3T_NAMESPACE': c.s3tNamespace,
      '--REGION': stack.region,
      '--ACCOUNT_ID': stack.account,
      ...(o.args ?? {}),
    },
    tags: { 'cblab:article': o.article },
  });
}

/** 記事単位でコスト配分タグを付ける（Cost Explorer で記事ごとに費用を切り出すため） */
export function tagArticle(scope: Construct, article: string): void {
  Tags.of(scope).add('cblab:article', article);
  Tags.of(scope).add('cblab:managed-by', 'cdk-l1');
}

export function cfnTags(article: string): CfnTag[] {
  return [
    { key: 'cblab:article', value: article },
    { key: 'cblab:managed-by', value: 'cdk-l1' },
  ];
}
