# Deployment Guide

## 1. Prerequisites

### Tools Required

| Tool | Minimum Version | Install |
|---|---|---|
| AWS CLI | v2.13+ | https://aws.amazon.com/cli/ |
| Python | 3.11+ | https://python.org |
| boto3 | 1.34+ | `pip install boto3` |
| jq | 1.6+ | `brew install jq` / `apt install jq` |
| bash | 4.0+ | macOS: `brew install bash` |

### AWS Account Requirements

#### Account A (Central Data Lake)

- IAM user or role with the following permissions:
  - `cloudformation:*`
  - `s3:*`
  - `iam:*` (to create roles)
  - `kms:*`
  - `lakeformation:*`
  - `glue:*`
  - `sts:GetCallerIdentity`

#### Account B (Data Engineering)

- IAM user or role with the following permissions:
  - `cloudformation:*`
  - `ec2:*` (for VPC resources)
  - `iam:*` (to create roles)
  - `secretsmanager:*`
  - `kms:*`
  - `redshift-serverless:*`
  - `airflow:*` (MWAA)
  - `s3:*`
  - `glue:*`
  - `sts:GetCallerIdentity`

### AWS CLI Named Profile Setup

```bash
# Account A profile
aws configure --profile central-lake-admin
# Enter: Account A Access Key ID, Secret, Region, output=json

# Account B profile
aws configure --profile dataeng-admin
# Enter: Account B Access Key ID, Secret, Region, output=json

# Verify both profiles
aws sts get-caller-identity --profile central-lake-admin
aws sts get-caller-identity --profile dataeng-admin
```

### Collect Required Values

Before deploying, gather:

| Value | How to Find |
|---|---|
| Account A ID | `aws sts get-caller-identity --profile central-lake-admin --query Account --output text` |
| Account B ID | `aws sts get-caller-identity --profile dataeng-admin --query Account --output text` |
| Account A VPC ID | Required only for VPC Peering. Find in EC2 console if Account A has a VPC |
| Account A VPC CIDR | The IPv4 CIDR block of Account A's VPC |
| Desired AWS Region | Ensure both accounts have the same region configured |

---

## 2. Automated Deployment (Recommended)

The `deploy.sh` script orchestrates all 11 phases in order.

```bash
chmod +x scripts/deploy.sh

./scripts/deploy.sh \
  --account-a-profile  central-lake-admin \
  --account-b-profile  dataeng-admin \
  --account-a-id       111111111111 \
  --account-b-id       222222222222 \
  --region             us-east-1 \
  --environment        prod \
  --redshift-admin-password 'MyS3cur3P@ssword!'
```

**Available flags:**

| Flag | Required | Description |
|---|---|---|
| `--account-a-profile` | Yes | AWS CLI profile name for Account A |
| `--account-b-profile` | Yes | AWS CLI profile name for Account B |
| `--account-a-id` | Yes | Account A AWS Account ID |
| `--account-b-id` | Yes | Account B AWS Account ID |
| `--region` | No (default: `us-east-1`) | Deployment region |
| `--environment` | No (default: `prod`) | Stack name suffix and config tier |
| `--redshift-admin-password` | Yes | Initial Redshift admin password (min 8 chars, uppercase, number, symbol) |
| `--dry-run` | No | Print actions without executing any AWS calls |

**Dry run (preview):**
```bash
./scripts/deploy.sh \
  --account-a-profile central-lake-admin \
  --account-b-profile dataeng-admin \
  --account-a-id 111111111111 \
  --account-b-id 222222222222 \
  --redshift-admin-password 'MyS3cur3P@ssword!' \
  --dry-run
```

### Expected Deployment Duration

| Phase | Component | Estimated Time |
|---|---|---|
| 1 | Account A S3 Buckets | 3–5 min |
| 2 | Account A IAM Roles | 2–3 min |
| 3 | Account A Lake Formation | 3–5 min |
| 4 | Account B VPC | 5–8 min |
| 5 | Account B IAM Roles | 2–3 min |
| 6 | Account B Secrets Manager | 2–4 min |
| 7 | Account B Redshift Serverless | 5–10 min |
| 8 | Account B MWAA | **15–25 min** (longest — MWAA environment creation) |
| 9 | DAG Upload | < 1 min |
| 10 | Lake Formation Bootstrap | 1–2 min |
| 11 | Redshift DDL | 3–5 min |
| **Total** | | **~45–65 minutes** |

---

## 3. Manual Deployment (Phase by Phase)

If you prefer to deploy each stack individually or need to troubleshoot a specific phase:

### Phase 1: Account A — S3 Buckets

```bash
aws cloudformation deploy \
  --profile          central-lake-admin \
  --region           us-east-1 \
  --stack-name       datalake-a-s3-prod \
  --template-file    infrastructure/account-a/cloudformation/s3-buckets.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    AccountBId=222222222222 \
    EnvironmentName=prod
```

### Phase 2: Account A — IAM Roles

```bash
aws cloudformation deploy \
  --profile          central-lake-admin \
  --region           us-east-1 \
  --stack-name       datalake-a-iam-prod \
  --template-file    infrastructure/account-a/cloudformation/iam-roles.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    AccountBId=222222222222 \
    EnvironmentName=prod \
    S3StackName=datalake-a-s3-prod
```

### Phase 3: Account A — Lake Formation

```bash
# Get your caller ARN for the admin parameter
CALLER_ARN=$(aws sts get-caller-identity \
  --profile central-lake-admin --query Arn --output text)

aws cloudformation deploy \
  --profile          central-lake-admin \
  --region           us-east-1 \
  --stack-name       datalake-a-lakeformation-prod \
  --template-file    infrastructure/account-a/cloudformation/lake-formation.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    S3StackName=datalake-a-s3-prod \
    IAMStackName=datalake-a-iam-prod \
    AccountBId=222222222222 \
    EnvironmentName=prod \
    LakeFormationAdminRoleArn=$CALLER_ARN
```

### Phase 4: Account B — VPC

```bash
aws cloudformation deploy \
  --profile          dataeng-admin \
  --region           us-east-1 \
  --stack-name       datalake-b-vpc-prod \
  --template-file    infrastructure/account-b/cloudformation/vpc.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    EnvironmentName=prod
```

### Phase 5: Account B — IAM Roles

```bash
aws cloudformation deploy \
  --profile          dataeng-admin \
  --region           us-east-1 \
  --stack-name       datalake-b-iam-prod \
  --template-file    infrastructure/account-b/cloudformation/iam-roles.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    EnvironmentName=prod \
    AccountAId=111111111111 \
    MWAABucketName=mwaa-datalake-222222222222-us-east-1
```

### Phase 6: Account B — Secrets Manager

```bash
aws cloudformation deploy \
  --profile          dataeng-admin \
  --region           us-east-1 \
  --stack-name       datalake-b-secrets-prod \
  --template-file    infrastructure/account-b/cloudformation/secrets-manager.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    EnvironmentName=prod \
    RedshiftAdminPassword='MyS3cur3P@ssword!'
```

### Phase 7: Account B — Redshift Serverless

```bash
aws cloudformation deploy \
  --profile          dataeng-admin \
  --region           us-east-1 \
  --stack-name       datalake-b-redshift-prod \
  --template-file    infrastructure/account-b/cloudformation/redshift-serverless.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    EnvironmentName=prod \
    VpcStackName=datalake-b-vpc-prod \
    IAMStackName=datalake-b-iam-prod \
    SecretsStackName=datalake-b-secrets-prod \
    RedshiftAdminPassword='MyS3cur3P@ssword!' \
    BaseRPU=32
```

### Phase 8: Account B — MWAA

```bash
aws cloudformation deploy \
  --profile          dataeng-admin \
  --region           us-east-1 \
  --stack-name       datalake-b-mwaa-prod \
  --template-file    infrastructure/account-b/cloudformation/mwaa.yaml \
  --capabilities     CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    EnvironmentName=prod \
    VpcStackName=datalake-b-vpc-prod \
    IAMStackName=datalake-b-iam-prod
```

### Phase 9: Upload DAGs and Requirements

```bash
# Get the MWAA bucket name from CloudFormation output
MWAA_BUCKET=$(aws cloudformation describe-stacks \
  --profile dataeng-admin \
  --stack-name datalake-b-mwaa-prod \
  --query "Stacks[0].Outputs[?OutputKey=='MWAABucketName'].OutputValue" \
  --output text)

# Upload DAGs
aws s3 sync \
  --profile dataeng-admin \
  airflow/dags/ s3://$MWAA_BUCKET/dags/

# Upload requirements
aws s3 cp \
  --profile dataeng-admin \
  airflow/requirements.txt s3://$MWAA_BUCKET/requirements.txt

echo "DAGs uploaded to s3://$MWAA_BUCKET/dags/"
```

### Phase 10: Lake Formation Bootstrap

```bash
AWS_PROFILE=central-lake-admin python3 \
  infrastructure/account-a/scripts/setup_lake_formation.py \
  --account-b-id  222222222222 \
  --s3-stack-name  datalake-a-s3-prod \
  --iam-stack-name datalake-a-iam-prod \
  --lf-stack-name  datalake-a-lakeformation-prod \
  --region         us-east-1
```

### Phase 11: Redshift DDL Bootstrap

```bash
# Substitute account ID placeholders
sed \
  -e 's/ACCOUNT_A_ID/111111111111/g' \
  -e 's/ACCOUNT_B_ID/222222222222/g' \
  redshift/stored_procedures/merge_staging_to_dimensional.sql \
  > /tmp/redshift_setup.sql

# Execute via Redshift Data API
STATEMENT_ID=$(aws redshift-data execute-statement \
  --profile        dataeng-admin \
  --region         us-east-1 \
  --workgroup-name datalake-wg \
  --database       datalake \
  --sql "$(cat /tmp/redshift_setup.sql)" \
  --query "Id" --output text)

echo "Statement ID: $STATEMENT_ID"

# Wait for completion
aws redshift-data wait statement-finished \
  --profile dataeng-admin \
  --id $STATEMENT_ID

echo "Redshift DDL complete"
```

---

## 4. Post-Deployment Checklist

Complete these manual steps after the automated deployment finishes:

### ✅ Step 1: Accept VPC Peering (Account A)

1. Log into Account A AWS Console → EC2 → VPC → Peering Connections
2. Find the pending request from Account B (Status: `Pending Acceptance`)
3. Click **Actions → Accept Request**

### ✅ Step 2: Add Account A Route Table Entries

In Account A's VPC, add routes in each relevant route table:

| Destination | Target |
|---|---|
| `10.1.0.0/16` (Account B CIDR) | `pcx-<peering-connection-id>` |

This enables Redshift queries from Account A to reach Account B resources (if needed).

### ✅ Step 3: Trigger Initial Secret Rotation

```bash
# Rotate ETL user secret to replace the auto-generated placeholder password
aws secretsmanager rotate-secret \
  --profile dataeng-admin \
  --secret-id datalake/redshift/etl-user-prod \
  --rotate-immediately
```

### ✅ Step 4: Set Airflow Variables in Secrets Manager

Update the placeholder in the analytics bucket variable:

```bash
aws secretsmanager put-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/account_a_raw_bucket" \
  --secret-string '"enterprise-datalake-raw-111111111111-us-east-1"'

aws secretsmanager put-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/account_a_id" \
  --secret-string '"111111111111"'
```

### ✅ Step 5: Configure Glue Job

Create the Glue job in Account B pointing to the uploaded script:

```bash
aws glue create-job \
  --profile dataeng-admin \
  --name raw-to-staging-etl \
  --role GlueExecutionRole-AccountB \
  --command '{
    "Name": "glueetl",
    "ScriptLocation": "s3://aws-glue-scripts-222222222222-us-east-1/raw_to_staging_etl.py",
    "PythonVersion": "3"
  }' \
  --default-arguments '{
    "--enable-metrics": "true",
    "--enable-spark-ui": "true",
    "--job-bookmark-option": "job-bookmark-enable",
    "--enable-continuous-cloudwatch-log": "true"
  }' \
  --glue-version "4.0" \
  --worker-type "G.1X" \
  --number-of-workers 10

# Upload the ETL script
aws s3 cp \
  --profile dataeng-admin \
  glue/jobs/raw_to_staging_etl.py \
  s3://aws-glue-scripts-222222222222-us-east-1/raw_to_staging_etl.py
```

### ✅ Step 6: Configure Glue Crawler

```bash
aws glue create-crawler \
  --profile dataeng-admin \
  --name datalake-raw-crawler \
  --role GlueExecutionRole-AccountB \
  --database-name datalake_raw \
  --targets '{
    "S3Targets": [{
      "Path": "s3://enterprise-datalake-raw-111111111111-us-east-1/raw/events/",
      "Exclusions": ["**/_SUCCESS", "**/_metadata"]
    }]
  }' \
  --schema-change-policy '{
    "UpdateBehavior": "UPDATE_IN_DATABASE",
    "DeleteBehavior": "DEPRECATE_IN_DATABASE"
  }'
```

### ✅ Step 7: Trigger First DAG Run

```bash
# Get MWAA CLI token
MWAA_ENV="datalake-orchestration"
WEB_TOKEN=$(aws airflow create-web-login-token \
  --profile dataeng-admin \
  --name $MWAA_ENV \
  --query "WebToken" --output text)

MWAA_URL=$(aws cloudformation describe-stacks \
  --profile dataeng-admin \
  --stack-name datalake-b-mwaa-prod \
  --query "Stacks[0].Outputs[?OutputKey=='MWAAWebserverUrl'].OutputValue" \
  --output text)

echo "MWAA UI: https://$MWAA_URL/aws_mwaa/aws-console-sso?login=true#$WEB_TOKEN"
```

Navigate to the MWAA UI, find `cross_account_serverless_etl`, and manually trigger a run for today's date.

---

## 5. Dev / Staging Environment Sizing

For non-production deployments, override these parameters to reduce cost:

```bash
# Smaller Redshift (8 RPU = 128 GB memory vs 32 RPU = 512 GB)
--parameter-overrides BaseRPU=8

# Smaller MWAA class
--parameter-overrides MWAAEnvironmentClass=mw1.small

# Single scheduler (no HA)
--parameter-overrides Schedulers=1
```

---

## 6. Teardown

```bash
chmod +x scripts/teardown.sh

./scripts/teardown.sh \
  --account-a-profile central-lake-admin \
  --account-b-profile dataeng-admin \
  --environment prod
```

> **Important:** S3 buckets are retained after stack deletion (`DeletionPolicy: Retain`). Add `--force-empty-buckets` to permanently delete all data. This action is **irreversible**.

---

## 7. Environment Promotion

To promote from `dev` → `staging` → `prod`:

```bash
for ENV in dev staging prod; do
  ./scripts/deploy.sh \
    --account-a-profile central-lake-admin \
    --account-b-profile dataeng-admin \
    --account-a-id 111111111111 \
    --account-b-id 222222222222 \
    --environment $ENV \
    --redshift-admin-password "$(aws secretsmanager get-secret-value \
        --secret-id "datalake/deployment-password-$ENV" \
        --query SecretString --output text)"
done
```

Each environment gets isolated stacks (`datalake-a-s3-dev`, `datalake-a-s3-staging`, `datalake-a-s3-prod`) that share no resources.
