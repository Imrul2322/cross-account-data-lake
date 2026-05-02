#!/usr/bin/env bash
# =============================================================================
# Cross-Account Data Lake — Full Environment Deployment Script
#
# Prerequisites:
#   - AWS CLI v2 configured with named profiles for both accounts
#   - jq installed (brew install jq / apt install jq)
#   - Python 3.11+ with boto3 installed (for Lake Formation bootstrap script)
#
# Named profile convention:
#   ACCOUNT_A_PROFILE — credentials for the Central Data Lake account
#   ACCOUNT_B_PROFILE — credentials for the Data Engineering account
#
# Usage:
#   chmod +x deploy.sh
#   ./deploy.sh \
#     --account-a-profile central-lake-admin \
#     --account-b-profile dataeng-admin \
#     --account-a-id 111111111111 \
#     --account-b-id 222222222222 \
#     --region us-east-1 \
#     --environment prod \
#     --redshift-admin-password 'YourSecureP@ss123' \
#     [--dry-run]
# =============================================================================

set -euo pipefail
IFS=$'\n\t'

# ── Colour helpers ────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()    { echo -e "${CYAN}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

# ── Argument Parsing ──────────────────────────────────────────────────────────
ACCOUNT_A_PROFILE=""
ACCOUNT_B_PROFILE=""
ACCOUNT_A_ID=""
ACCOUNT_B_ID=""
REGION="us-east-1"
ENVIRONMENT="prod"
REDSHIFT_ADMIN_PASSWORD=""
DRY_RUN=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --account-a-profile)        ACCOUNT_A_PROFILE="$2";       shift 2 ;;
        --account-b-profile)        ACCOUNT_B_PROFILE="$2";       shift 2 ;;
        --account-a-id)             ACCOUNT_A_ID="$2";            shift 2 ;;
        --account-b-id)             ACCOUNT_B_ID="$2";            shift 2 ;;
        --region)                   REGION="$2";                  shift 2 ;;
        --environment)              ENVIRONMENT="$2";             shift 2 ;;
        --redshift-admin-password)  REDSHIFT_ADMIN_PASSWORD="$2"; shift 2 ;;
        --dry-run)                  DRY_RUN=true;                 shift ;;
        *) error "Unknown argument: $1" ;;
    esac
done

[[ -z "$ACCOUNT_A_PROFILE" ]] && error "--account-a-profile is required"
[[ -z "$ACCOUNT_B_PROFILE" ]] && error "--account-b-profile is required"
[[ -z "$ACCOUNT_A_ID"      ]] && error "--account-a-id is required"
[[ -z "$ACCOUNT_B_ID"      ]] && error "--account-b-id is required"
[[ -z "$REDSHIFT_ADMIN_PASSWORD" ]] && error "--redshift-admin-password is required"

# ── Helper: CloudFormation Deploy ─────────────────────────────────────────────
cfn_deploy() {
    local profile="$1" stack_name="$2" template="$3"
    shift 3
    local params=("$@")

    info "Deploying stack: ${stack_name} (profile: ${profile})"

    if [[ "$DRY_RUN" == "true" ]]; then
        warn "[DRY RUN] Would deploy: ${stack_name}"
        return 0
    fi

    aws cloudformation deploy \
        --profile          "${profile}" \
        --region           "${REGION}" \
        --stack-name       "${stack_name}" \
        --template-file    "${template}" \
        --capabilities     CAPABILITY_NAMED_IAM \
        --parameter-overrides "${params[@]}" \
        --no-fail-on-empty-changeset

    success "Stack deployed: ${stack_name}"
}

# ── Helper: Wait for Stack ────────────────────────────────────────────────────
wait_for_stack() {
    local profile="$1" stack_name="$2"
    info "Waiting for stack: ${stack_name}"
    aws cloudformation wait stack-create-complete \
        --profile    "${profile}" \
        --region     "${REGION}" \
        --stack-name "${stack_name}" 2>/dev/null || \
    aws cloudformation wait stack-update-complete \
        --profile    "${profile}" \
        --region     "${REGION}" \
        --stack-name "${stack_name}" 2>/dev/null || true
}

# ── Helper: Get Stack Output ───────────────────────────────────────────────────
get_stack_output() {
    local profile="$1" stack_name="$2" output_key="$3"
    aws cloudformation describe-stacks \
        --profile    "${profile}" \
        --region     "${REGION}" \
        --stack-name "${stack_name}" \
        --query      "Stacks[0].Outputs[?OutputKey=='${output_key}'].OutputValue" \
        --output     text
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INFRA_DIR="${SCRIPT_DIR}/../infrastructure"

# ── Stack Name Convention ─────────────────────────────────────────────────────
S3_STACK="datalake-a-s3-${ENVIRONMENT}"
IAM_A_STACK="datalake-a-iam-${ENVIRONMENT}"
LF_STACK="datalake-a-lakeformation-${ENVIRONMENT}"
VPC_STACK="datalake-b-vpc-${ENVIRONMENT}"
VPC_PEER_STACK="datalake-b-vpc-peering-${ENVIRONMENT}"
IAM_B_STACK="datalake-b-iam-${ENVIRONMENT}"
SECRETS_STACK="datalake-b-secrets-${ENVIRONMENT}"
REDSHIFT_STACK="datalake-b-redshift-${ENVIRONMENT}"
MWAA_STACK="datalake-b-mwaa-${ENVIRONMENT}"

echo ""
info "=========================================="
info " Cross-Account Data Lake Deployment"
info " Account A (Central):  ${ACCOUNT_A_ID}"
info " Account B (DataEng):  ${ACCOUNT_B_ID}"
info " Region:               ${REGION}"
info " Environment:          ${ENVIRONMENT}"
info " Dry Run:              ${DRY_RUN}"
info "=========================================="
echo ""

# =============================================================================
# PHASE 1: Account A — S3 Buckets
# =============================================================================
info "── Phase 1: Account A S3 Buckets ──────────────────────────────────────"

cfn_deploy "${ACCOUNT_A_PROFILE}" "${S3_STACK}" \
    "${INFRA_DIR}/account-a/cloudformation/s3-buckets.yaml" \
    "AccountBId=${ACCOUNT_B_ID}" \
    "EnvironmentName=${ENVIRONMENT}"

# =============================================================================
# PHASE 2: Account A — IAM Cross-Account Roles
# =============================================================================
info "── Phase 2: Account A IAM Roles ───────────────────────────────────────"

cfn_deploy "${ACCOUNT_A_PROFILE}" "${IAM_A_STACK}" \
    "${INFRA_DIR}/account-a/cloudformation/iam-roles.yaml" \
    "AccountBId=${ACCOUNT_B_ID}" \
    "EnvironmentName=${ENVIRONMENT}" \
    "S3StackName=${S3_STACK}"

# =============================================================================
# PHASE 3: Account A — Lake Formation
# =============================================================================
info "── Phase 3: Account A Lake Formation ──────────────────────────────────"

CALLER_ARN=$(aws sts get-caller-identity \
    --profile "${ACCOUNT_A_PROFILE}" \
    --query   "Arn" \
    --output  text)

cfn_deploy "${ACCOUNT_A_PROFILE}" "${LF_STACK}" \
    "${INFRA_DIR}/account-a/cloudformation/lake-formation.yaml" \
    "S3StackName=${S3_STACK}" \
    "IAMStackName=${IAM_A_STACK}" \
    "AccountBId=${ACCOUNT_B_ID}" \
    "EnvironmentName=${ENVIRONMENT}" \
    "LakeFormationAdminRoleArn=${CALLER_ARN}"

# =============================================================================
# PHASE 4: Account B — VPC Networking
# =============================================================================
info "── Phase 4: Account B VPC ─────────────────────────────────────────────"

cfn_deploy "${ACCOUNT_B_PROFILE}" "${VPC_STACK}" \
    "${INFRA_DIR}/account-b/cloudformation/vpc.yaml" \
    "EnvironmentName=${ENVIRONMENT}"

# =============================================================================
# PHASE 5: Account B — IAM Execution Roles
# =============================================================================
info "── Phase 5: Account B IAM Roles ───────────────────────────────────────"

MWAA_BUCKET_NAME="mwaa-datalake-${ACCOUNT_B_ID}-${REGION}"

cfn_deploy "${ACCOUNT_B_PROFILE}" "${IAM_B_STACK}" \
    "${INFRA_DIR}/account-b/cloudformation/iam-roles.yaml" \
    "EnvironmentName=${ENVIRONMENT}" \
    "AccountAId=${ACCOUNT_A_ID}" \
    "MWAABucketName=${MWAA_BUCKET_NAME}"

# =============================================================================
# PHASE 6: Account B — Secrets Manager
# =============================================================================
info "── Phase 6: Account B Secrets Manager ─────────────────────────────────"

cfn_deploy "${ACCOUNT_B_PROFILE}" "${SECRETS_STACK}" \
    "${INFRA_DIR}/account-b/cloudformation/secrets-manager.yaml" \
    "EnvironmentName=${ENVIRONMENT}" \
    "RedshiftAdminPassword=${REDSHIFT_ADMIN_PASSWORD}"

# =============================================================================
# PHASE 7: Account B — Redshift Serverless
# =============================================================================
info "── Phase 7: Account B Redshift Serverless ─────────────────────────────"

REDSHIFT_BASE_RPU=32
[[ "${ENVIRONMENT}" != "prod" ]] && REDSHIFT_BASE_RPU=8

cfn_deploy "${ACCOUNT_B_PROFILE}" "${REDSHIFT_STACK}" \
    "${INFRA_DIR}/account-b/cloudformation/redshift-serverless.yaml" \
    "EnvironmentName=${ENVIRONMENT}" \
    "VpcStackName=${VPC_STACK}" \
    "IAMStackName=${IAM_B_STACK}" \
    "SecretsStackName=${SECRETS_STACK}" \
    "RedshiftAdminPassword=${REDSHIFT_ADMIN_PASSWORD}" \
    "BaseRPU=${REDSHIFT_BASE_RPU}"

# =============================================================================
# PHASE 8: Account B — MWAA
# =============================================================================
info "── Phase 8: Account B MWAA ────────────────────────────────────────────"

cfn_deploy "${ACCOUNT_B_PROFILE}" "${MWAA_STACK}" \
    "${INFRA_DIR}/account-b/cloudformation/mwaa.yaml" \
    "EnvironmentName=${ENVIRONMENT}" \
    "VpcStackName=${VPC_STACK}" \
    "IAMStackName=${IAM_B_STACK}"

# =============================================================================
# PHASE 9: Upload DAGs and requirements to MWAA S3 bucket
# =============================================================================
info "── Phase 9: Upload MWAA DAGs ───────────────────────────────────────────"

MWAA_BUCKET=$(get_stack_output "${ACCOUNT_B_PROFILE}" "${MWAA_STACK}" "MWAABucketName")

if [[ "$DRY_RUN" == "false" ]]; then
    aws s3 sync \
        --profile "${ACCOUNT_B_PROFILE}" \
        --region  "${REGION}" \
        "${SCRIPT_DIR}/../airflow/dags/" \
        "s3://${MWAA_BUCKET}/dags/"

    aws s3 cp \
        --profile "${ACCOUNT_B_PROFILE}" \
        --region  "${REGION}" \
        "${SCRIPT_DIR}/../airflow/requirements.txt" \
        "s3://${MWAA_BUCKET}/requirements.txt"

    success "DAGs and requirements uploaded to s3://${MWAA_BUCKET}/"
else
    warn "[DRY RUN] Would sync DAGs to s3://${MWAA_BUCKET}/dags/"
fi

# =============================================================================
# PHASE 10: Lake Formation Bootstrap (Python script)
# =============================================================================
info "── Phase 10: Lake Formation Bootstrap ─────────────────────────────────"

DRY_RUN_FLAG=""
[[ "$DRY_RUN" == "true" ]] && DRY_RUN_FLAG="--dry-run"

AWS_PROFILE="${ACCOUNT_A_PROFILE}" python3 \
    "${INFRA_DIR}/account-a/scripts/setup_lake_formation.py" \
    --account-b-id  "${ACCOUNT_B_ID}" \
    --s3-stack-name "${S3_STACK}" \
    --iam-stack-name "${IAM_A_STACK}" \
    --lf-stack-name "${LF_STACK}" \
    --region        "${REGION}" \
    ${DRY_RUN_FLAG}

# =============================================================================
# PHASE 11: Redshift DDL Bootstrap
# =============================================================================
info "── Phase 11: Redshift Schema Bootstrap ────────────────────────────────"

REDSHIFT_WORKGROUP="datalake-wg"

if [[ "$DRY_RUN" == "false" ]]; then
    # Substitute account ID placeholders in the DDL script
    TEMP_SQL=$(mktemp /tmp/setup_redshift_XXXXXX.sql)
    sed \
        -e "s/ACCOUNT_A_ID/${ACCOUNT_A_ID}/g" \
        -e "s/ACCOUNT_B_ID/${ACCOUNT_B_ID}/g" \
        "${SCRIPT_DIR}/../redshift/stored_procedures/merge_staging_to_dimensional.sql" \
        > "${TEMP_SQL}"

    STATEMENT_ID=$(aws redshift-data execute-statement \
        --profile        "${ACCOUNT_B_PROFILE}" \
        --region         "${REGION}" \
        --workgroup-name "${REDSHIFT_WORKGROUP}" \
        --database       "datalake" \
        --sql            "$(cat "${TEMP_SQL}")" \
        --query          "Id" \
        --output         text)

    rm -f "${TEMP_SQL}"

    info "Redshift DDL statement ID: ${STATEMENT_ID} — waiting for completion"

    while true; do
        STATUS=$(aws redshift-data describe-statement \
            --profile "${ACCOUNT_B_PROFILE}" \
            --region  "${REGION}" \
            --id      "${STATEMENT_ID}" \
            --query   "Status" --output text)
        [[ "${STATUS}" == "FINISHED" ]] && { success "Redshift DDL complete"; break; }
        [[ "${STATUS}" == "FAILED"   ]] && error "Redshift DDL failed — check redshift-data describe-statement --id ${STATEMENT_ID}"
        info "  Status: ${STATUS} — waiting 15s"
        sleep 15
    done
else
    warn "[DRY RUN] Would execute Redshift DDL via redshift-data"
fi

# =============================================================================
# Summary
# =============================================================================
echo ""
info "=========================================="
success " Deployment complete!"
info "=========================================="
echo ""
info "Account A stacks: ${S3_STACK}, ${IAM_A_STACK}, ${LF_STACK}"
info "Account B stacks: ${VPC_STACK}, ${IAM_B_STACK}, ${SECRETS_STACK}, ${REDSHIFT_STACK}, ${MWAA_STACK}"
echo ""

if [[ "$DRY_RUN" == "false" ]]; then
    MWAA_URL=$(get_stack_output "${ACCOUNT_B_PROFILE}" "${MWAA_STACK}" "MWAAWebserverUrl")
    info "MWAA Airflow UI: https://${MWAA_URL}"
fi

info ""
info "Next steps:"
info "  1. Accept the VPC Peering request in Account A"
info "  2. Add Account A VPC route tables pointing to Account B CIDR"
info "  3. Trigger the 'cross_account_serverless_etl' DAG in Airflow"
info "  4. Monitor Glue job metrics in CloudWatch namespace 'DataLake/ETL'"
