# Infrastructure Reference

All infrastructure is defined as AWS CloudFormation templates. This document provides a complete parameter, resource, and output reference for every stack.

---

## Deployment Order

Stacks must be deployed in the following order due to cross-stack `ImportValue` dependencies:

```
Phase 1  →  Account A: s3-buckets.yaml
Phase 2  →  Account A: iam-roles.yaml          (depends on: s3-buckets)
Phase 3  →  Account A: lake-formation.yaml     (depends on: s3-buckets, iam-roles)
Phase 4  →  Account B: vpc.yaml
Phase 5  →  Account B: iam-roles.yaml          (depends on: Account A stack names only)
Phase 6  →  Account B: secrets-manager.yaml    (depends on: vpc)
Phase 7  →  Account B: redshift-serverless.yaml (depends on: vpc, iam-roles, secrets-manager)
Phase 8  →  Account B: mwaa.yaml               (depends on: vpc, iam-roles)
Phase 9  →  Account B: vpc-peering.yaml        (depends on: vpc — requires Account A VPC ID)
```

---

## Account A Stacks

### Stack 1: `s3-buckets.yaml`

**Purpose:** Creates the three core data lake S3 buckets, KMS CMK, and the Lake Formation service role. Also creates a dedicated access logs bucket.

**File:** `infrastructure/account-a/cloudformation/s3-buckets.yaml`

#### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `AccountBId` | String | — | AWS Account ID for Account B. Used in bucket policies to allow cross-account access |
| `EnvironmentName` | String | `prod` | Deployment environment. Allowed: `dev`, `staging`, `prod` |
| `RawBucketName` | String | `enterprise-datalake-raw` | Prefix for the raw data bucket. Full name: `{prefix}-{accountId}-{region}` |
| `StagingBucketName` | String | `enterprise-datalake-staging` | Prefix for the staging data bucket |
| `AnalyticsBucketName` | String | `enterprise-datalake-analytics` | Prefix for the analytics/UNLOAD target bucket |
| `LogsBucketName` | String | `enterprise-datalake-access-logs` | Prefix for the S3 server access logs bucket |

#### Key Resources

| Resource | Type | Notes |
|---|---|---|
| `AccessLogsBucket` | `AWS::S3::Bucket` | Receives S3 server access logs from all other buckets. `DeletionPolicy: Retain` |
| `RawDataBucket` | `AWS::S3::Bucket` | Raw data. Versioning enabled, Glacier lifecycle, EventBridge notifications |
| `StagingDataBucket` | `AWS::S3::Bucket` | Staging data. 30-day expiry lifecycle |
| `AnalyticsDataBucket` | `AWS::S3::Bucket` | Analytics exports. Intelligent-Tiering lifecycle |
| `DataLakeKMSKey` | `AWS::KMS::Key` | CMK for all S3 encryption. Annual rotation enabled. Cross-account grants to Account B roles |
| `LakeFormationServiceRole` | `AWS::IAM::Role` | Assumed by Lake Formation service for credential vending |

#### Outputs

| Output Key | Export Name | Description |
|---|---|---|
| `RawDataBucketName` | `{StackName}-RawDataBucket` | Raw bucket name (referenced by other stacks) |
| `RawDataBucketArn` | `{StackName}-RawDataBucketArn` | Raw bucket ARN (used by Lake Formation registration) |
| `StagingDataBucketName` | `{StackName}-StagingDataBucket` | Staging bucket name |
| `AnalyticsDataBucketName` | `{StackName}-AnalyticsDataBucket` | Analytics bucket name |
| `DataLakeKMSKeyArn` | `{StackName}-KMSKeyArn` | KMS key ARN (imported by IAM and Lake Formation stacks) |
| `LakeFormationServiceRoleArn` | `{StackName}-LakeFormationRoleArn` | LF service role ARN |

---

### Stack 2: `iam-roles.yaml` (Account A)

**Purpose:** Creates three IAM roles in Account A that Account B services assume. Each role is scoped to minimum required permissions on specific S3 prefixes and enforces an `ExternalId` condition.

**File:** `infrastructure/account-a/cloudformation/iam-roles.yaml`

#### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `AccountBId` | String | — | Account B AWS Account ID. Included in the trust policy principal |
| `EnvironmentName` | String | `prod` | Used to construct the `ExternalId` string |
| `S3StackName` | String | — | Name of the S3 buckets stack. Used for `ImportValue` cross-stack references |

#### Key Resources

| Resource | Type | ExternalId | Trusted Principal |
|---|---|---|---|
| `CrossAccountGlueRole` | `AWS::IAM::Role` | `glue-cross-account-{env}` | `GlueExecutionRole-AccountB` |
| `CrossAccountMWAARole` | `AWS::IAM::Role` | `mwaa-cross-account-{env}` | `MWAAExecutionRole-AccountB` |
| `CrossAccountRedshiftRole` | `AWS::IAM::Role` | `redshift-cross-account-{env}` | `RedshiftServerlessRole-AccountB` |

#### Outputs

| Output Key | Export Name |
|---|---|
| `CrossAccountGlueRoleArn` | `{StackName}-CrossAccountGlueRoleArn` |
| `CrossAccountMWAARoleArn` | `{StackName}-CrossAccountMWAARoleArn` |
| `CrossAccountRedshiftRoleArn` | `{StackName}-CrossAccountRedshiftRoleArn` |

---

### Stack 3: `lake-formation.yaml`

**Purpose:** Configures AWS Lake Formation as the authoritative access control layer. Switches from IAM-only mode to Lake Formation mode, creates the LF-Tag ontology, creates Glue Catalog databases, assigns tags to databases, and grants TBAC permissions to Account B principal ARNs.

**File:** `infrastructure/account-a/cloudformation/lake-formation.yaml`

#### Parameters

| Parameter | Type | Description |
|---|---|---|
| `S3StackName` | String | S3 buckets stack name (for bucket ARN imports) |
| `IAMStackName` | String | IAM roles stack name (for cross-account role ARN imports) |
| `AccountBId` | String | Account B ID |
| `EnvironmentName` | String | Environment name |
| `LakeFormationAdminRoleArn` | String | ARN of the IAM role/user designated as Lake Formation admin |

#### Key Resources

| Resource | Type | Notes |
|---|---|---|
| `LakeFormationSettings` | `AWS::LakeFormation::DataLakeSettings` | Disables default IAM-only access; sets admins |
| `RawBucketRegistration` | `AWS::LakeFormation::Resource` | Registers raw S3 bucket; LF takes credential-vending authority |
| `TagConfidential` | `AWS::LakeFormation::Tag` | Values: `True`, `False` |
| `TagDepartment` | `AWS::LakeFormation::Tag` | Values: `Marketing`, `Finance`, `Engineering`, `HR`, `Operations`, `Analytics` |
| `TagDataQuality` | `AWS::LakeFormation::Tag` | Values: `Raw`, `Validated`, `Curated`, `Certified` |
| `TagRetentionPolicy` | `AWS::LakeFormation::Tag` | Values: `Short`, `Standard`, `Long`, `Indefinite` |
| `RawDatabase` | `AWS::Glue::Database` | Catalog database `datalake_raw` |
| `StagingDatabase` | `AWS::Glue::Database` | Catalog database `datalake_staging` |
| `AnalyticsDatabase` | `AWS::Glue::Database` | Catalog database `datalake_analytics` |
| `GlueRoleRawReadGrant` | `AWS::LakeFormation::PrincipalPermissions` | SELECT on `DataQuality=Raw,Validated AND Confidential=False` |
| `GlueRoleStagingWriteGrant` | `AWS::LakeFormation::PrincipalPermissions` | CREATE_TABLE on `DataQuality=Validated` databases |
| `MWAARoleDescribeGrant` | `AWS::LakeFormation::PrincipalPermissions` | DESCRIBE on all quality tiers |
| `RedshiftRoleAnalyticsGrant` | `AWS::LakeFormation::PrincipalPermissions` | SELECT/INSERT on `DataQuality=Certified` |

---

## Account B Stacks

### Stack 4: `vpc.yaml`

**Purpose:** Creates the complete networking foundation for Account B compute resources. Includes dual-AZ private subnets for MWAA and Redshift, public subnets with NAT Gateways for outbound internet access, and VPC Interface/Gateway endpoints to keep AWS service traffic off the public internet.

**File:** `infrastructure/account-b/cloudformation/vpc.yaml`

#### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `EnvironmentName` | String | `prod` | Appended to all resource Name tags |
| `VpcCidr` | String | `10.1.0.0/16` | CIDR for the entire VPC |
| `MWAAPrivateSubnet1Cidr` | String | `10.1.0.0/24` | MWAA subnet AZ-a |
| `MWAAPrivateSubnet2Cidr` | String | `10.1.1.0/24` | MWAA subnet AZ-b |
| `RedshiftPrivateSubnet1Cidr` | String | `10.1.2.0/24` | Redshift subnet AZ-a |
| `RedshiftPrivateSubnet2Cidr` | String | `10.1.3.0/24` | Redshift subnet AZ-b |
| `PublicSubnet1Cidr` | String | `10.1.4.0/24` | Public subnet AZ-a (NAT GW) |
| `PublicSubnet2Cidr` | String | `10.1.5.0/24` | Public subnet AZ-b (NAT GW) |

#### Key Resources

| Resource | Type | Notes |
|---|---|---|
| `VPC` | `AWS::EC2::VPC` | DNS hostnames and resolution enabled |
| `InternetGateway` | `AWS::EC2::InternetGateway` | Public internet access for NAT Gateways |
| `NatGateway1` / `NatGateway2` | `AWS::EC2::NatGateway` | One per AZ for HA outbound access |
| `MWAASecurityGroup` | `AWS::EC2::SecurityGroup` | Self-referencing ingress for intra-cluster communication |
| `RedshiftSecurityGroup` | `AWS::EC2::SecurityGroup` | Ingress port 5439 from MWAA SG only |
| `VPCEndpointSecurityGroup` | `AWS::EC2::SecurityGroup` | HTTPS 443 from MWAA and Redshift SGs |
| `S3GatewayEndpoint` | `AWS::EC2::VPCEndpoint` | Gateway type (free); routes all S3 traffic privately |
| `SecretsManagerEndpoint` | `AWS::EC2::VPCEndpoint` | Interface type; private DNS for `secretsmanager` |
| `GlueEndpoint` | `AWS::EC2::VPCEndpoint` | Interface type; private DNS for `glue` |
| `KMSEndpoint` | `AWS::EC2::VPCEndpoint` | Interface type; private DNS for `kms` |

#### Outputs

| Output Key | Export Name |
|---|---|
| `VpcId` | `{StackName}-VpcId` |
| `VpcCidr` | `{StackName}-VpcCidr` |
| `MWAAPrivateSubnet1Id` | `{StackName}-MWAAPrivateSubnet1` |
| `MWAAPrivateSubnet2Id` | `{StackName}-MWAAPrivateSubnet2` |
| `RedshiftPrivateSubnet1Id` | `{StackName}-RedshiftPrivateSubnet1` |
| `RedshiftPrivateSubnet2Id` | `{StackName}-RedshiftPrivateSubnet2` |
| `MWAASecurityGroupId` | `{StackName}-MWAASecurityGroup` |
| `RedshiftSecurityGroupId` | `{StackName}-RedshiftSecurityGroup` |

---

### Stack 5: `vpc-peering.yaml`

**Purpose:** Initiates a VPC Peering connection from Account B to Account A's VPC and adds route table entries so that MWAA and Redshift traffic destined for Account A's CIDR is routed through the peering link rather than the NAT Gateway.

**File:** `infrastructure/account-b/cloudformation/vpc-peering.yaml`

> **Note:** This stack only creates the peering *request*. An administrator in Account A must accept it in the EC2 console and add a corresponding route in Account A's route tables pointing back to Account B's CIDR.

#### Parameters

| Parameter | Type | Description |
|---|---|---|
| `EnvironmentName` | String | Environment tag |
| `VpcStackName` | String | Account B VPC stack name |
| `AccountAId` | String | Account A AWS Account ID |
| `AccountAVpcId` | String | VPC ID to peer with in Account A |
| `AccountAVpcCidr` | String | CIDR block of Account A VPC (e.g. `10.0.0.0/16`) |
| `AccountARoleArn` | String | IAM role ARN in Account A with `ec2:AcceptVpcPeeringConnection` for automated acceptance |

#### Outputs

| Output Key | Description |
|---|---|
| `VPCPeeringConnectionId` | Share with Account A team to accept the request |

---

### Stack 6: `iam-roles.yaml` (Account B)

**Purpose:** Creates the three execution roles that Account B services use. Each role can assume its corresponding cross-account role in Account A, uses VPC endpoints for AWS API calls, and is scoped to only the services and resources it needs.

**File:** `infrastructure/account-b/cloudformation/iam-roles.yaml`

#### Parameters

| Parameter | Type | Description |
|---|---|---|
| `EnvironmentName` | String | Environment suffix for role names |
| `AccountAId` | String | Account A ID (for constructing cross-account role ARNs) |
| `MWAABucketName` | String | MWAA S3 bucket name (for scoped S3 permissions) |

#### Key Resources

| Resource | Trust Principal | Key Permissions |
|---|---|---|
| `GlueExecutionRole` | `glue.amazonaws.com` | `AWSGlueServiceRole` managed policy + `sts:AssumeRole` on Account A Glue role + local Glue S3 access |
| `MWAAExecutionRole` | `airflow-env.amazonaws.com`, `airflow.amazonaws.com` | MWAA bucket access + `sts:AssumeRole` on Account A MWAA role + Glue job control + Secrets Manager read + Redshift Data API |
| `RedshiftServerlessRole` | `redshift-serverless.amazonaws.com`, `redshift.amazonaws.com` | `sts:AssumeRole` on Account A Redshift role + local S3 + Glue Catalog + Lake Formation |

---

### Stack 7: `secrets-manager.yaml`

**Purpose:** Creates all Secrets Manager secrets with KMS encryption and configures automatic 30-day rotation using the AWS-hosted rotation Lambda. Also creates the Airflow connection and variable secrets resolved by the MWAA Secrets Manager backend.

**File:** `infrastructure/account-b/cloudformation/secrets-manager.yaml`

#### Parameters

| Parameter | Type | Notes |
|---|---|---|
| `EnvironmentName` | String | Appended to secret names |
| `RedshiftNamespace` | String | Default: `datalake-ns` |
| `RedshiftWorkgroup` | String | Default: `datalake-wg` |
| `RedshiftDatabase` | String | Default: `datalake` |
| `RedshiftAdminUser` | String | Default: `admin` |
| `RedshiftAdminPassword` | String | `NoEcho: true`. Rotated on day 30 |

#### Key Resources

| Resource | Secret Name | Rotation |
|---|---|---|
| `SecretsKMSKey` | CMK for all secrets encryption | Annual key rotation |
| `RedshiftAdminSecret` | `datalake/redshift/admin-{env}` | Every 30 days |
| `RedshiftETLUserSecret` | `datalake/redshift/etl-user-{env}` | Every 30 days; password auto-generated |
| `AirflowRedshiftConnectionSecret` | `airflow/connections/redshift_default` | Not rotated (IAM-based connection) |
| `AirflowAccountABucketsSecret` | `airflow/variables/account_a_raw_bucket` | Manual update when bucket changes |

---

### Stack 8: `redshift-serverless.yaml`

**Purpose:** Deploys the Redshift Serverless Namespace (database/user container) and Workgroup (compute layer) into the private Redshift subnets. Enhanced VPC Routing is enabled, forcing all COPY/UNLOAD traffic through VPC endpoints.

**File:** `infrastructure/account-b/cloudformation/redshift-serverless.yaml`

#### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `EnvironmentName` | String | `prod` | — |
| `VpcStackName` | String | — | For subnet and SG imports |
| `IAMStackName` | String | — | For Redshift IAM role ARN import |
| `SecretsStackName` | String | — | Reserved for future secret ARN references |
| `RedshiftNamespaceName` | String | `datalake-ns` | Namespace name |
| `RedshiftWorkgroupName` | String | `datalake-wg` | Workgroup name |
| `RedshiftDatabaseName` | String | `datalake` | Initial database |
| `RedshiftAdminUser` | String | `admin` | Admin username |
| `RedshiftAdminPassword` | String | `NoEcho: true` | Initial password |
| `BaseRPU` | Number | `32` | Base Redshift Processing Units. Range: 8–512. `32 RPU = 512 GB memory` |

#### Key Resources

| Resource | Type | Notes |
|---|---|---|
| `RedshiftNamespace` | `AWS::RedshiftServerless::Namespace` | Log exports: userlog, connectionlog, useractivitylog |
| `RedshiftWorkgroup` | `AWS::RedshiftServerless::Workgroup` | Enhanced VPC routing, auto_mv enabled, search_path configured |
| `RedshiftComputeUsageAlarm` | `AWS::CloudWatch::Alarm` | Alerts on high compute seconds (potential runaway query) |

#### Outputs

| Output Key | Export Name |
|---|---|
| `RedshiftNamespaceName` | `{StackName}-NamespaceName` |
| `RedshiftWorkgroupName` | `{StackName}-WorkgroupName` |
| `RedshiftEndpoint` | `{StackName}-EndpointAddress` |
| `RedshiftDatabaseName` | `{StackName}-DatabaseName` |

---

### Stack 9: `mwaa.yaml`

**Purpose:** Deploys the Amazon MWAA (Managed Airflow) environment. Creates the MWAA S3 bucket for DAGs/requirements/plugins, configures the Airflow environment with the Secrets Manager backend, and sets up CloudWatch log streaming for all Airflow components.

**File:** `infrastructure/account-b/cloudformation/mwaa.yaml`

#### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `EnvironmentName` | String | `prod` | — |
| `VpcStackName` | String | — | For subnet and SG imports |
| `IAMStackName` | String | — | For MWAA execution role ARN import |
| `MWAAEnvironmentName` | String | `datalake-orchestration` | Airflow environment name |
| `MWAAAirflowVersion` | String | `2.9.2` | Airflow runtime version |
| `MWAAEnvironmentClass` | String | `mw1.medium` | Worker instance size. Allowed: `mw1.micro` through `mw1.xlarge` |
| `MinWorkers` | Number | `1` | Minimum auto-scale workers |
| `MaxWorkers` | Number | `10` | Maximum auto-scale workers |
| `Schedulers` | Number | `2` | Number of schedulers (2 for HA) |
| `DagS3Path` | String | `dags/` | S3 prefix for DAG files |
| `RequirementsS3Path` | String | `requirements.txt` | Requirements file path in S3 |
| `WeeklyMaintenanceWindowStart` | String | `MON:03:00` | UTC maintenance window |

#### Key Airflow Configuration Options

| Config Key | Value | Effect |
|---|---|---|
| `secrets.backend` | SecretsManagerBackend | Enables SM secret resolution |
| `core.parallelism` | 128 | Max concurrent task instances |
| `core.max_active_runs_per_dag` | 5 | Prevents runaway concurrent DAG runs |
| `celery.worker_concurrency` | 16 | Tasks per worker process |
| `scheduler.min_file_process_interval` | 30 | Seconds between DAG file re-scans |

#### Outputs

| Output Key | Export Name |
|---|---|
| `MWAAEnvironmentArn` | `{StackName}-MWAAEnvironmentArn` |
| `MWAAWebserverUrl` | `{StackName}-MWAAWebserverUrl` |
| `MWAABucketName` | `{StackName}-MWAABucketName` |

---

## Cross-Stack Dependency Graph

```
account-a/s3-buckets
    ├── account-a/iam-roles  (imports: RawDataBucket, StagingDataBucket, AnalyticsDataBucket, KMSKeyArn)
    └── account-a/lake-formation (imports: RawDataBucketArn, LakeFormationRoleArn)
            └── (imports from iam-roles: CrossAccountGlueRoleArn, CrossAccountMWAARoleArn, CrossAccountRedshiftRoleArn)

account-b/vpc
    ├── account-b/secrets-manager  (imports: RedshiftSecurityGroup, RedshiftPrivateSubnets)
    ├── account-b/redshift-serverless (imports: VpcId, RedshiftSubnets, RedshiftSecurityGroup)
    ├── account-b/mwaa             (imports: MWAASubnets, MWAASecurityGroup)
    └── account-b/vpc-peering      (imports: MWAAPrivateRouteTables, RedshiftPrivateRouteTable)

account-b/iam-roles
    ├── account-b/redshift-serverless (imports: RedshiftServerlessRoleArn)
    └── account-b/mwaa             (imports: MWAAExecutionRoleArn)
```
