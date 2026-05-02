# =============================================================================
# Cross-Account Serverless Data Lake — Developer Makefile
#
# Prerequisites: aws-cli v2, python 3.11+, boto3, jq
#
# Quick start:
#   make help                         → list all targets
#   make validate                     → lint all CloudFormation templates
#   make deploy-dev                   → full dev environment deploy
#   make upload-glue-scripts          → push Glue scripts to S3
#   make sync-dags                    → push DAGs to MWAA bucket
#   make run-etl DATE=2026-05-01      → manually trigger ETL DAG for a date
#   make backfill START=2026-04-01 END=2026-04-30 → backfill a date range
#   make test                         → run unit tests
# =============================================================================

SHELL := /bin/bash
.ONESHELL:
.PHONY: help validate deploy-dev deploy-staging deploy-prod teardown-dev \
        upload-glue-scripts sync-dags run-etl backfill \
        setup-crawlers setup-redshift bootstrap-lf \
        logs-glue logs-mwaa logs-redshift \
        test test-unit lint \
        cost-estimate status clean

# ── Required environment variables ────────────────────────────────────────────
ACCOUNT_A_PROFILE  ?= central-lake-admin
ACCOUNT_B_PROFILE  ?= dataeng-admin
ACCOUNT_A_ID       ?= $(shell aws sts get-caller-identity --profile $(ACCOUNT_A_PROFILE) --query Account --output text 2>/dev/null)
ACCOUNT_B_ID       ?= $(shell aws sts get-caller-identity --profile $(ACCOUNT_B_PROFILE) --query Account --output text 2>/dev/null)
REGION             ?= us-east-1
ENVIRONMENT        ?= dev
RS_PASSWORD        ?= ChangeMe123!

# ── Derived values ─────────────────────────────────────────────────────────────
MWAA_ENV_NAME      := datalake-orchestration
MWAA_BUCKET        := mwaa-datalake-$(ACCOUNT_B_ID)-$(REGION)
GLUE_ASSETS_BUCKET := aws-glue-scripts-$(ACCOUNT_B_ID)-$(REGION)
MWAA_STACK         := datalake-b-mwaa-$(ENVIRONMENT)

# ── Colours ─────────────────────────────────────────────────────────────────
CYAN  := \033[0;36m
GREEN := \033[0;32m
RESET := \033[0m

# =============================================================================
# HELP
# =============================================================================

help: ## Show this help message
	@echo ""
	@printf "  $(CYAN)Cross-Account Data Lake — Make Targets$(RESET)\n\n"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-30s$(RESET) %s\n", $$1, $$2}'
	@echo ""

# =============================================================================
# VALIDATION
# =============================================================================

validate: ## Lint all CloudFormation templates with cfn-lint
	@echo "── Validating CloudFormation templates ─────────────────────────────"
	@which cfn-lint > /dev/null 2>&1 || pip install cfn-lint -q
	@find infrastructure/ -name "*.yaml" -exec cfn-lint {} \; && \
	  printf "$(GREEN)All templates valid$(RESET)\n" || \
	  printf "\033[0;31mValidation errors found$(RESET)\n"

validate-aws: ## Validate templates using AWS CloudFormation (requires AWS access)
	@for template in infrastructure/account-a/cloudformation/*.yaml; do
	  echo "  Validating $$template (Account A)"
	  aws cloudformation validate-template \
	    --profile $(ACCOUNT_A_PROFILE) --region $(REGION) \
	    --template-body file://$$template > /dev/null && echo "    ✓ $$template"
	done
	@for template in infrastructure/account-b/cloudformation/*.yaml; do
	  echo "  Validating $$template (Account B)"
	  aws cloudformation validate-template \
	    --profile $(ACCOUNT_B_PROFILE) --region $(REGION) \
	    --template-body file://$$template > /dev/null && echo "    ✓ $$template"
	done

# =============================================================================
# DEPLOYMENT
# =============================================================================

deploy-dev: ## Deploy the full environment to dev
	@echo "── Deploying DEV environment ────────────────────────────────────────"
	ENVIRONMENT=dev bash scripts/deploy.sh \
	  --account-a-profile $(ACCOUNT_A_PROFILE) \
	  --account-b-profile $(ACCOUNT_B_PROFILE) \
	  --account-a-id      $(ACCOUNT_A_ID) \
	  --account-b-id      $(ACCOUNT_B_ID) \
	  --region            $(REGION) \
	  --environment       dev \
	  --redshift-admin-password "$(RS_PASSWORD)"

deploy-staging: ## Deploy the full environment to staging
	@ENVIRONMENT=staging bash scripts/deploy.sh \
	  --account-a-profile $(ACCOUNT_A_PROFILE) \
	  --account-b-profile $(ACCOUNT_B_PROFILE) \
	  --account-a-id      $(ACCOUNT_A_ID) \
	  --account-b-id      $(ACCOUNT_B_ID) \
	  --region            $(REGION) \
	  --environment       staging \
	  --redshift-admin-password "$(RS_PASSWORD)"

deploy-prod: ## Deploy the full environment to prod (requires confirmation)
	@read -p "Deploy to PRODUCTION? (yes/no): " confirm && \
	  [[ "$$confirm" == "yes" ]] || (echo "Aborted." && exit 1)
	@ENVIRONMENT=prod bash scripts/deploy.sh \
	  --account-a-profile $(ACCOUNT_A_PROFILE) \
	  --account-b-profile $(ACCOUNT_B_PROFILE) \
	  --account-a-id      $(ACCOUNT_A_ID) \
	  --account-b-id      $(ACCOUNT_B_ID) \
	  --region            $(REGION) \
	  --environment       prod \
	  --redshift-admin-password "$(RS_PASSWORD)"

teardown-dev: ## Destroy the dev environment (S3 data retained)
	@bash scripts/teardown.sh \
	  --account-a-profile $(ACCOUNT_A_PROFILE) \
	  --account-b-profile $(ACCOUNT_B_PROFILE) \
	  --environment dev

dry-run: ## Preview all deployment changes without executing
	@bash scripts/deploy.sh \
	  --account-a-profile $(ACCOUNT_A_PROFILE) \
	  --account-b-profile $(ACCOUNT_B_PROFILE) \
	  --account-a-id      $(ACCOUNT_A_ID) \
	  --account-b-id      $(ACCOUNT_B_ID) \
	  --region            $(REGION) \
	  --environment       $(ENVIRONMENT) \
	  --redshift-admin-password "$(RS_PASSWORD)" \
	  --dry-run

# =============================================================================
# ASSET UPLOADS
# =============================================================================

upload-glue-scripts: ## Upload all Glue PySpark scripts to S3
	@echo "── Uploading Glue scripts ───────────────────────────────────────────"
	@aws s3 sync \
	  --profile $(ACCOUNT_B_PROFILE) \
	  --region  $(REGION) \
	  glue/jobs/ \
	  s3://$(GLUE_ASSETS_BUCKET)/scripts/ \
	  --exclude "*.pyc" --exclude "__pycache__/*"
	@printf "$(GREEN)Scripts uploaded to s3://$(GLUE_ASSETS_BUCKET)/scripts/$(RESET)\n"

sync-dags: ## Sync Airflow DAGs and requirements to MWAA S3 bucket
	@echo "── Syncing DAGs to MWAA ────────────────────────────────────────────"
	@aws s3 sync \
	  --profile $(ACCOUNT_B_PROFILE) \
	  --region  $(REGION) \
	  airflow/dags/ \
	  s3://$(MWAA_BUCKET)/dags/ \
	  --delete
	@aws s3 cp \
	  --profile $(ACCOUNT_B_PROFILE) \
	  --region  $(REGION) \
	  airflow/requirements.txt \
	  s3://$(MWAA_BUCKET)/requirements.txt
	@printf "$(GREEN)DAGs synced to s3://$(MWAA_BUCKET)/dags/$(RESET)\n"

# =============================================================================
# SETUP SCRIPTS
# =============================================================================

setup-crawlers: ## Create/update all Glue crawlers and run initial catalog bootstrap
	@echo "── Setting up Glue crawlers ────────────────────────────────────────"
	@AWS_PROFILE=$(ACCOUNT_B_PROFILE) python3 glue/crawlers/setup_crawlers.py \
	  --account-a-id $(ACCOUNT_A_ID) \
	  --account-b-id $(ACCOUNT_B_ID) \
	  --region       $(REGION) \
	  --environment  $(ENVIRONMENT)

bootstrap-lf: ## Bootstrap Lake Formation tags and permissions in Account A
	@echo "── Bootstrapping Lake Formation ────────────────────────────────────"
	@AWS_PROFILE=$(ACCOUNT_A_PROFILE) python3 \
	  infrastructure/account-a/scripts/setup_lake_formation.py \
	  --account-b-id  $(ACCOUNT_B_ID) \
	  --s3-stack-name  datalake-a-s3-$(ENVIRONMENT) \
	  --iam-stack-name datalake-a-iam-$(ENVIRONMENT) \
	  --lf-stack-name  datalake-a-lakeformation-$(ENVIRONMENT) \
	  --region         $(REGION)

setup-redshift: ## Run Redshift DDL bootstrap (schemas, users, stored procedures)
	@echo "── Setting up Redshift schemas ─────────────────────────────────────"
	@TEMP_SQL=$$(mktemp /tmp/redshift_setup_XXXXXX.sql)
	@sed \
	  -e "s/ACCOUNT_A_ID/$(ACCOUNT_A_ID)/g" \
	  -e "s/ACCOUNT_B_ID/$(ACCOUNT_B_ID)/g" \
	  redshift/stored_procedures/merge_staging_to_dimensional.sql > $$TEMP_SQL
	@STMT_ID=$$(aws redshift-data execute-statement \
	  --profile        $(ACCOUNT_B_PROFILE) \
	  --region         $(REGION) \
	  --workgroup-name datalake-wg \
	  --database       datalake \
	  --sql            "$$(cat $$TEMP_SQL)" \
	  --query          "Id" --output text)
	@echo "Statement ID: $$STMT_ID — waiting..."
	@aws redshift-data wait statement-finished \
	  --profile $(ACCOUNT_B_PROFILE) --id $$STMT_ID
	@rm -f $$TEMP_SQL
	@printf "$(GREEN)Redshift setup complete$(RESET)\n"

# =============================================================================
# PIPELINE OPERATIONS
# =============================================================================

DATE ?= $(shell date +%Y-%m-%d)

run-etl: ## Trigger the main ETL DAG for DATE (default: today). Usage: make run-etl DATE=2026-05-01
	@echo "── Triggering ETL DAG for $(DATE) ──────────────────────────────────"
	@WEB_TOKEN=$$(aws airflow create-web-login-token \
	  --profile $(ACCOUNT_B_PROFILE) \
	  --name    $(MWAA_ENV_NAME) \
	  --query   "WebToken" --output text)
	@MWAA_URL=$$(aws cloudformation describe-stacks \
	  --profile    $(ACCOUNT_B_PROFILE) \
	  --stack-name $(MWAA_STACK) \
	  --query      "Stacks[0].Outputs[?OutputKey=='MWAAWebserverUrl'].OutputValue" \
	  --output text)
	@curl -s -X POST "https://$$MWAA_URL/api/v1/dags/cross_account_serverless_etl/dagRuns" \
	  -H "Authorization: Bearer $$WEB_TOKEN" \
	  -H "Content-Type: application/json" \
	  -d "{\"logical_date\": \"$(DATE)T02:00:00Z\", \"conf\": {}}" | python3 -m json.tool
	@printf "$(GREEN)DAG triggered for $(DATE)$(RESET)\n"

START ?= $(shell date -d "7 days ago" +%Y-%m-%d 2>/dev/null || date -v-7d +%Y-%m-%d)
END   ?= $(shell date +%Y-%m-%d)

backfill: ## Trigger backfill DAG for a date range. Usage: make backfill START=2026-04-01 END=2026-04-30
	@echo "── Triggering backfill: $(START) → $(END) ──────────────────────────"
	@WEB_TOKEN=$$(aws airflow create-web-login-token \
	  --profile $(ACCOUNT_B_PROFILE) --name $(MWAA_ENV_NAME) \
	  --query "WebToken" --output text)
	@MWAA_URL=$$(aws cloudformation describe-stacks \
	  --profile $(ACCOUNT_B_PROFILE) --stack-name $(MWAA_STACK) \
	  --query "Stacks[0].Outputs[?OutputKey=='MWAAWebserverUrl'].OutputValue" --output text)
	@curl -s -X POST "https://$$MWAA_URL/api/v1/dags/cross_account_backfill/dagRuns" \
	  -H "Authorization: Bearer $$WEB_TOKEN" \
	  -H "Content-Type: application/json" \
	  -d "{\"conf\": {\"start_date\": \"$(START)\", \"end_date\": \"$(END)\"}}" | python3 -m json.tool
	@printf "$(GREEN)Backfill DAG triggered: $(START) → $(END)$(RESET)\n"

# =============================================================================
# LOGS AND MONITORING
# =============================================================================

logs-glue: ## Tail Glue ETL job logs (last 100 lines)
	@aws logs filter-log-events \
	  --profile     $(ACCOUNT_B_PROFILE) \
	  --region      $(REGION) \
	  --log-group-name /aws-glue/jobs/output \
	  --start-time  $$(date -d "2 hours ago" +%s)000 \
	  --query "events[*].message" \
	  --output text 2>/dev/null | tail -100

logs-mwaa: ## Tail MWAA task logs for errors (last 30 lines)
	@aws logs filter-log-events \
	  --profile          $(ACCOUNT_B_PROFILE) \
	  --region           $(REGION) \
	  --log-group-name   "airflow-$(MWAA_ENV_NAME)-Task" \
	  --filter-pattern   "ERROR" \
	  --start-time       $$(date -d "2 hours ago" +%s)000 \
	  --query            "events[*].message" \
	  --output text 2>/dev/null | tail -30

status: ## Show current status of all pipeline components
	@echo ""
	@echo "═══ Data Lake Pipeline Status ═══════════════════════════════════════"
	@echo ""
	@echo "MWAA Environment:"
	@aws mwaa get-environment --profile $(ACCOUNT_B_PROFILE) \
	  --name $(MWAA_ENV_NAME) \
	  --query "Environment.{Status:Status,Class:EnvironmentClass,Workers:MaxWorkers}" \
	  --output table 2>/dev/null || echo "  Not deployed"
	@echo ""
	@echo "Redshift Workgroup:"
	@aws redshift-serverless get-workgroup --profile $(ACCOUNT_B_PROFILE) \
	  --workgroup-name datalake-wg \
	  --query "workgroup.{Status:status,RPU:baseCapacity,Endpoint:endpoint.address}" \
	  --output table 2>/dev/null || echo "  Not deployed"
	@echo ""
	@echo "Last 3 Glue job runs:"
	@aws glue get-job-runs --profile $(ACCOUNT_B_PROFILE) \
	  --job-name raw-to-staging-etl --max-results 3 \
	  --query "JobRuns[*].{State:JobRunState,Date:StartedOn,Duration:ExecutionTime}" \
	  --output table 2>/dev/null || echo "  No runs found"
	@echo ""

# =============================================================================
# TESTING
# =============================================================================

test: test-unit ## Run all tests

test-unit: ## Run unit tests for ETL transformations and DAG structure
	@echo "── Running unit tests ──────────────────────────────────────────────"
	@pip install pytest pyspark==3.5.0 apache-airflow==2.9.2 -q 2>/dev/null || true
	@python -m pytest tests/ -v --tb=short --no-header -q

lint: ## Lint Python files with flake8 and black
	@echo "── Linting Python files ────────────────────────────────────────────"
	@pip install flake8 black -q 2>/dev/null || true
	@python -m black --check glue/ airflow/ tests/ && echo "  black: OK"
	@python -m flake8 glue/ airflow/ tests/ --max-line-length=120 --ignore=E501,W503 && echo "  flake8: OK"

format: ## Auto-format Python files with black
	@python -m black glue/ airflow/ tests/

# =============================================================================
# COST
# =============================================================================

cost-estimate: ## Show estimated monthly costs for the current environment
	@echo ""
	@echo "═══ Estimated Monthly Costs ($(ENVIRONMENT)) ════════════════════════"
	@echo ""
	@echo "  MWAA   mw1.medium × 2 schedulers + 1-10 workers  ≈  \$380"
	@echo "  Glue   G.1X × 10 workers × 1h/day × 30d          ≈  \$215"
	@echo "  Redshift Serverless 32 RPU × 1.5h/day × 30d      ≈  \$290"
	@echo "  S3     ~500 GB stored + lifecycle                  ≈  \$45"
	@echo "  KMS    ~100K API calls/day                         ≈  \$10"
	@echo "  VPC    4 Interface endpoints + NAT                 ≈  \$95"
	@echo "  Other  CloudWatch, Secrets, transfer               ≈  \$25"
	@echo "  ─────────────────────────────────────────────────────────"
	@echo "  Total                                              ≈  \$1,060/month"
	@echo ""
	@echo "  Dev estimate (8 RPU, mw1.small):                  ≈  \$140/month"
	@echo ""

# =============================================================================
# CLEANUP
# =============================================================================

clean: ## Remove local temporary files (.pyc, __pycache__, test artifacts)
	@find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	@find . -name "*.pyc"   -delete 2>/dev/null || true
	@find . -name "*.pyo"   -delete 2>/dev/null || true
	@find . -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	@find . -name "*.egg-info"    -exec rm -rf {} + 2>/dev/null || true
	@printf "$(GREEN)Cleaned$(RESET)\n"
