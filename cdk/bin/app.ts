#!/usr/bin/env node
/**
 * 記事11専用の検証環境（AWS CDK / L1 コンストラクトのみ・スタック 1 つ）
 * このスタックだけで記事11の検証に必要なリソースがすべて揃う。他の記事のリソースには依存しない。
 */
import { App } from 'aws-cdk-lib';
import { Art11VariantStack } from '../lib/stack';

const app = new App();
const ctx = (k: string, d: string): string => (app.node.tryGetContext(k) ?? d).toString();

new Art11VariantStack(app, 'Cb11-IcebergV3Variant', {
  env: { account: process.env.CDK_DEFAULT_ACCOUNT, region: process.env.CDK_DEFAULT_REGION ?? 'ap-northeast-1' },
  prefix: ctx('prefix', 'cb11'),
  rows: ctx('rows', '30000000'),
  workers: Number(ctx('workers', '10')),
});
