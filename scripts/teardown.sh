#!/usr/bin/env bash
# =============================================================================
# Cross-Account Data Lake — Teardown Script
#
# Deletes ALL stacks in reverse dependency order.
# S3 buckets have DeletionPolicy: Retain — empty and delete manually if needed.
#
# Usage:
#   chmod +x teardown.sh
#   ./teardown.sh \
#     --account-a-profile central-lake-admin \
#     --account-b-profile dataeng-admin \
#     --region us-east-1 \
#     --environment prod \
#     [--force-empty-buckets]    # WARNING: permanently deletes all S3 data
# =============================================================================

set -euo pipefail

RED='\033[0;31m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

ACCOUNT_A_PROFILE=""
ACCOUNT_B_PROFILE=""
REGION="us-east-1"
ENVIRONMENT="prod"
FORCE_EMPTY_BUCKETS=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --account-a-profile)   ACCOUNT_A_PROFILE="$2"; shift 2 ;;
        --account-b-profile)   ACCOUNT_B_PROFILE="$2"; shift 2 ;;
        --region)              REGION="$2";             shift 2 ;;
        --environment)         ENVIRONMENT="$2";        shift 2 ;;
        --force-empty-buckets) FORCE_EMPTY_BUCKETS=true; shift ;;
        *) error "Unknown argument: $1" ;;
    esac
done

[[ -z "$ACCOUNT_A_PROFILE" ]] && error "--account-a-profile required"
[[ -z "$ACCOUNT_B_PROFILE" ]] && error "--account-b-profile required"

warn "This will DELETE the following CloudFormation stacks:"
warn "  Account B: mwaa, redshift, secrets, iam, vpc-peering, vpc"
warn "  Account A: lake-formation, iam, s3 (S3 buckets RETAINED)"
echo ""
read -rp "Are you sure? (type 'yes' to confirm): " CONFIRM
[[ "$CONFIRM" != "yes" ]] && { info "Aborted."; exit 0; }

delete_stack() {
    local profile="$1" stack_name="$2"
    info "Deleting stack: ${stack_name}"
    aws cloudformation delete-stack \
        --profile    "${profile}" \
        --region     "${REGION}" \
        --stack-name "${stack_name}" 2>/dev/null || true
    aws cloudformation wait stack-delete-complete \
        --profile    "${profile}" \
        --region     "${REGION}" \
        --stack-name "${stack_name}" 2>/dev/null || true
    info "Deleted: ${stack_name}"
}

empty_bucket() {
    local profile="$1" bucket_name="$2"
    warn "Emptying bucket: ${bucket_name} (ALL DATA WILL BE LOST)"
    aws s3 rm "s3://${bucket_name}" --recursive --profile "${profile}" --region "${REGION}" || true
    aws s3api delete-bucket-lifecycle --bucket "${bucket_name}" --profile "${profile}" --region "${REGION}" 2>/dev/null || true
}

# Account B teardown (reverse dependency order)
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-mwaa-${ENVIRONMENT}"
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-redshift-${ENVIRONMENT}"
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-secrets-${ENVIRONMENT}"
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-iam-${ENVIRONMENT}"
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-vpc-peering-${ENVIRONMENT}"
delete_stack "${ACCOUNT_B_PROFILE}" "datalake-b-vpc-${ENVIRONMENT}"

# Account A teardown
delete_stack "${ACCOUNT_A_PROFILE}" "datalake-a-lakeformation-${ENVIRONMENT}"
delete_stack "${ACCOUNT_A_PROFILE}" "datalake-a-iam-${ENVIRONMENT}"
delete_stack "${ACCOUNT_A_PROFILE}" "datalake-a-s3-${ENVIRONMENT}"

if [[ "${FORCE_EMPTY_BUCKETS}" == "true" ]]; then
    warn "Emptying S3 buckets (DeletionPolicy=Retain means CloudFormation left them intact)"
    ACCOUNT_A_ID=$(aws sts get-caller-identity --profile "${ACCOUNT_A_PROFILE}" --query Account --output text)
    for BUCKET_SUFFIX in raw staging analytics; do
        empty_bucket "${ACCOUNT_A_PROFILE}" "enterprise-datalake-${BUCKET_SUFFIX}-${ACCOUNT_A_ID}-${REGION}"
    done
fi

info "Teardown complete."
