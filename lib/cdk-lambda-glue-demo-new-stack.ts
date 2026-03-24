import * as cdk from 'aws-cdk-lib';
import { Construct } from 'constructs';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as glue from 'aws-cdk-lib/aws-glue';

export class CdkLambdaGlueDemoNewStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Lambda
    new lambda.Function(this, 'MyLambda', {
      runtime: lambda.Runtime.NODEJS_18_X,
      handler: 'index.handler',
      code: lambda.Code.fromInline(`
        exports.handler = async () => {
          return "Hello from Lambda!";
        };
      `),
    });

    // Glue Job
    new glue.CfnJob(this, 'MyGlueJob', {
      name: 'MyFirstGlueJob',
      role: 'arn:aws:iam::437836833767:role/Demo_role',
      command: {
        name: 'glueetl',
        pythonVersion: '3',
        scriptLocation: 's3://my-glue-scripts123/script.py',
      },
      maxRetries: 1,
      timeout: 60,
    });
  }
}