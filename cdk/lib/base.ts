import { CfnOutput, Stack } from 'aws-cdk-lib';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as s3tables from 'aws-cdk-lib/aws-s3tables';
import { Construct } from 'constructs';
import { CommonRefs, cfnTags } from './l1-helpers';

export interface LabBaseProps {
  /** この記事のリソース名の接頭辞（例: cb11） */
  readonly prefix: string;
  /** 記事番号（コスト配分タグに使う） */
  readonly article: string;
}

/**
 * この記事専用の土台（L1 のみ）。他の記事とは一切共有しない。
 *  - S3 バケット: <prefix>-lake-<account>-<region>（スクリプト、Glue Data Catalog 側の Iceberg、結果）
 *  - Glue Data Catalog のデータベース: <prefix>_db
 *  - S3 Tables のテーブルバケット <prefix>-tables と namespace <prefix>_ns
 *  - Glue ジョブ実行ロール: <prefix>-glue-job-role
 */
export class LabBase extends Construct {
  public readonly refs: CommonRefs;

  constructor(scope: Construct, id: string, props: LabBaseProps) {
    super(scope, id);
    const stack = Stack.of(this);
    const p = props.prefix;
    const tags = cfnTags(props.article);

    const bucketName = `${p}-lake-${stack.account}-${stack.region}`;
    const bucket = new s3.CfnBucket(this, 'LakeBucket', {
      bucketName,
      bucketEncryption: { serverSideEncryptionConfiguration: [{ serverSideEncryptionByDefault: { sseAlgorithm: 'AES256' } }] },
      publicAccessBlockConfiguration: { blockPublicAcls: true, blockPublicPolicy: true, ignorePublicAcls: true, restrictPublicBuckets: true },
      ownershipControls: { rules: [{ objectOwnership: 'BucketOwnerEnforced' }] },
      lifecycleConfiguration: {
        rules: [
          { id: 'expire-tmp', status: 'Enabled', prefix: 'tmp/', expirationInDays: 3 },
          { id: 'expire-sparkui', status: 'Enabled', prefix: 'sparkui/', expirationInDays: 14 },
        ],
      },
      tags,
    });

    const databaseName = `${p}_db`;
    const db = new glue.CfnDatabase(this, 'GlueDb', {
      catalogId: stack.account,
      databaseInput: { name: databaseName, locationUri: `s3://${bucketName}/warehouse/` },
    });

    const tableBucketName = `${p}-tables`;
    const tb = new s3tables.CfnTableBucket(this, 'TableBucket', {
      tableBucketName,
      unreferencedFileRemoval: { status: 'Enabled', unreferencedDays: 3, noncurrentDays: 10 },
    });
    const s3tNamespace = `${p}_ns`;
    const ns = new s3tables.CfnNamespace(this, 'TableNamespace', { namespace: s3tNamespace, tableBucketArn: tb.attrTableBucketArn });
    const tableBucketArn = tb.attrTableBucketArn;

    const glueRoleName = `${p}-glue-job-role`;
    const glueRole = new iam.CfnRole(this, 'GlueJobRole', {
      roleName: glueRoleName,
      assumeRolePolicyDocument: {
        Version: '2012-10-17',
        Statement: [{ Effect: 'Allow', Principal: { Service: 'glue.amazonaws.com' }, Action: 'sts:AssumeRole' }],
      },
      managedPolicyArns: [`arn:${stack.partition}:iam::aws:policy/service-role/AWSGlueServiceRole`],
      policies: [{
        policyName: 'lab-data-access',
        policyDocument: {
          Version: '2012-10-17',
          Statement: [
            { Sid: 'LakeBucket', Effect: 'Allow', Action: ['s3:GetObject', 's3:PutObject', 's3:DeleteObject', 's3:ListBucket', 's3:GetBucketLocation'], Resource: [bucket.attrArn, `${bucket.attrArn}/*`] },
            // Glue Data Catalog と、S3 Tables の連携カタログ（s3tablescatalog/<bucket>）の両方
            { Sid: 'GlueCatalog', Effect: 'Allow', Action: ['glue:GetCatalog', 'glue:GetCatalogs', 'glue:*Database*', 'glue:*Table*', 'glue:*Partition*'], Resource: '*' },
            { Sid: 'LakeFormation', Effect: 'Allow', Action: ['lakeformation:GetDataAccess'], Resource: '*' },
            { Sid: 'S3Tables', Effect: 'Allow', Action: ['s3tables:*'], Resource: [tableBucketArn, `${tableBucketArn}/*`] },
            { Sid: 'Metrics', Effect: 'Allow', Action: ['cloudwatch:PutMetricData'], Resource: '*' },
          ],
        },
      }],
      tags,
    });

    this.refs = {
      prefix: p, bucketName, bucketArn: bucket.attrArn, glueRoleArn: glueRole.attrArn, glueRoleName,
      databaseName, tableBucketArn, tableBucketName, s3tNamespace, dbResource: db, nsResource: ns,
    };

    new CfnOutput(stack, 'BucketName', { value: bucketName });
    new CfnOutput(stack, 'GlueDatabase', { value: databaseName });
    new CfnOutput(stack, 'TableBucketArn', { value: tableBucketArn });
    new CfnOutput(stack, 'S3TablesNamespace', { value: s3tNamespace });
    new CfnOutput(stack, 'GlueRoleArn', { value: glueRole.attrArn });
  }
}
