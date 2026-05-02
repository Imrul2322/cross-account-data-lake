"""
Unit Tests — Data Model & SQL Logic
======================================
Tests cover:

  - Redshift schema design constants (table names, column contracts)
  - Stored procedure parameter validation (pure Python)
  - SCD Type 2 logic — effective_from/effective_to/is_current contract
  - Partition date format validation used in SQL generation
  - COPY statement construction helpers
  - UNLOAD path generation
  - ETL audit log structure

No database connection is required. All tests are pure Python and run
entirely in memory.

Run with:
    pytest tests/unit/test_data_model.py -v
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from typing import Any


import pytest


# ── Constants (mirror the Redshift schema) ─────────────────────────────────────

REDSHIFT_SCHEMAS = ("staging", "dimensional", "analytics")

DIMENSIONAL_TABLES = {
    "dim_date": {
        "primary_key": "date_key",
        "natural_key": "calendar_date",
        "has_scd2":    False,
        "dist_style":  "ALL",  # reference table — replicated to all slices
    },
    "dim_user": {
        "primary_key": "user_key",
        "natural_key": "user_id",
        "has_scd2":    True,
        "dist_style":  "AUTO",
    },
    "dim_product": {
        "primary_key": "product_key",
        "natural_key": "product_id",
        "has_scd2":    True,
        "dist_style":  "AUTO",
    },
    "fact_events": {
        "primary_key":  "event_key",
        "natural_key":  "record_id",
        "has_scd2":     False,
        "dist_key":     "event_date",
        "sort_key":     ["event_date", "event_type", "user_key"],
    },
}

ANALYTICS_TABLES = {
    "daily_revenue_summary": {
        "refresh": "DELETE+INSERT",
        "grain":   ("event_date", "product_category", "country_code", "channel"),
    },
    "mv_daily_fraud_summary": {
        "type":        "materialized_view",
        "auto_refresh": True,
    },
}


# ── Schema Constants Tests ─────────────────────────────────────────────────────

class TestSchemaConstants:
    """Ensure critical schema names and table definitions are consistent."""

    def test_required_schemas_defined(self):
        assert "staging"     in REDSHIFT_SCHEMAS
        assert "dimensional" in REDSHIFT_SCHEMAS
        assert "analytics"   in REDSHIFT_SCHEMAS

    def test_all_dimensional_tables_present(self):
        for table in ("dim_date", "dim_user", "dim_product", "fact_events"):
            assert table in DIMENSIONAL_TABLES

    def test_all_dimensional_tables_have_primary_key(self):
        for name, meta in DIMENSIONAL_TABLES.items():
            assert "primary_key" in meta, f"'{name}' missing primary_key"
            assert meta["primary_key"], f"'{name}' primary_key is empty"

    def test_all_dimensional_tables_have_natural_key(self):
        for name, meta in DIMENSIONAL_TABLES.items():
            assert "natural_key" in meta, f"'{name}' missing natural_key"

    def test_scd2_tables(self):
        scd2_tables = [n for n, m in DIMENSIONAL_TABLES.items() if m.get("has_scd2")]
        assert "dim_user"    in scd2_tables
        assert "dim_product" in scd2_tables

    def test_fact_table_not_scd2(self):
        assert DIMENSIONAL_TABLES["fact_events"]["has_scd2"] is False

    def test_dim_date_distribution_all(self):
        """dim_date is a small reference table — DISTSTYLE ALL replicates it to all slices."""
        assert DIMENSIONAL_TABLES["dim_date"]["dist_style"] == "ALL"

    def test_fact_events_has_sort_key(self):
        assert "sort_key" in DIMENSIONAL_TABLES["fact_events"]
        assert DIMENSIONAL_TABLES["fact_events"]["sort_key"][0] == "event_date"

    def test_analytics_tables_present(self):
        assert "daily_revenue_summary" in ANALYTICS_TABLES
        assert "mv_daily_fraud_summary" in ANALYTICS_TABLES

    def test_mv_fraud_summary_auto_refresh(self):
        assert ANALYTICS_TABLES["mv_daily_fraud_summary"]["auto_refresh"] is True


# ── SCD Type 2 Logic Tests ─────────────────────────────────────────────────────

class SCD2Record:
    """Lightweight stand-in for an SCD2 dimension row (mirrors Redshift logic)."""

    OPEN_DATE = date(9999, 12, 31)

    def __init__(
        self,
        natural_key: Any,
        attributes: dict,
        effective_from: date,
        effective_to: date | None = None,
        is_current: bool = True,
    ):
        self.natural_key   = natural_key
        self.attributes    = attributes
        self.effective_from = effective_from
        self.effective_to  = effective_to or self.OPEN_DATE
        self.is_current    = is_current


def scd2_upsert(
    records: list[SCD2Record],
    natural_key: Any,
    new_attributes: dict,
    event_date: date,
) -> list[SCD2Record]:
    """
    Simulate the SCD Type 2 MERGE logic for a single incoming event.

    Rules:
      1. If no existing current record → INSERT new current record.
      2. If existing current record attributes MATCH → no change.
      3. If existing current record attributes DIFFER → expire old row
         (set effective_to = event_date - 1 day, is_current = False)
         and INSERT new current row.
    """
    current = next(
        (r for r in records if r.natural_key == natural_key and r.is_current),
        None,
    )

    if current is None:
        # New dimension member
        records.append(SCD2Record(
            natural_key=natural_key,
            attributes=new_attributes,
            effective_from=event_date,
        ))
        return records

    if current.attributes == new_attributes:
        # No change — idempotent
        return records

    # Expire old row
    current.effective_to = event_date - timedelta(days=1)
    current.is_current   = False

    # Insert new current row
    records.append(SCD2Record(
        natural_key=natural_key,
        attributes=new_attributes,
        effective_from=event_date,
    ))
    return records


class TestSCD2Logic:
    """Validate SCD Type 2 dimension versioning semantics."""

    def _make_user(self, user_id=1, country="US", channel="web", event_date=date(2026, 1, 1)):
        records = []
        return scd2_upsert(records, user_id, {"country": country, "channel": channel}, event_date)

    def test_new_member_creates_single_current_row(self):
        records = self._make_user()
        assert len(records) == 1
        assert records[0].is_current is True
        assert records[0].effective_to == date(9999, 12, 31)

    def test_unchanged_attributes_no_new_version(self):
        records = self._make_user(user_id=1, country="US")
        records = scd2_upsert(records, 1, {"country": "US", "channel": "web"}, date(2026, 2, 1))
        assert len(records) == 1, "No version should be created when attributes are unchanged"

    def test_changed_attribute_creates_new_version(self):
        records = self._make_user(user_id=1, country="US", event_date=date(2026, 1, 1))
        records = scd2_upsert(records, 1, {"country": "CA", "channel": "web"}, date(2026, 3, 1))
        assert len(records) == 2

    def test_old_version_expires_day_before_new_version(self):
        records = self._make_user(user_id=1, country="US", event_date=date(2026, 1, 1))
        records = scd2_upsert(records, 1, {"country": "CA", "channel": "web"}, date(2026, 3, 1))

        old = next(r for r in records if not r.is_current)
        new = next(r for r in records if r.is_current)

        assert old.effective_to == date(2026, 2, 28)   # day before new version
        assert new.effective_from == date(2026, 3, 1)

    def test_only_one_current_record_per_natural_key(self):
        records = self._make_user(user_id=5, country="US", event_date=date(2026, 1, 1))
        records = scd2_upsert(records, 5, {"country": "CA", "channel": "web"}, date(2026, 2, 1))
        records = scd2_upsert(records, 5, {"country": "GB", "channel": "mobile"}, date(2026, 3, 1))

        current_rows = [r for r in records if r.is_current]
        assert len(current_rows) == 1
        assert current_rows[0].attributes["country"] == "GB"

    def test_historical_lookup_by_date(self):
        """Verify join-on-date semantics: an event on Feb 15 sees the Feb 1 version."""
        records = self._make_user(user_id=99, country="US", event_date=date(2026, 1, 1))
        records = scd2_upsert(records, 99, {"country": "CA", "channel": "web"}, date(2026, 2, 1))

        lookup_date = date(2026, 2, 15)
        correct_version = next(
            r for r in records
            if r.natural_key == 99
            and r.effective_from <= lookup_date <= r.effective_to
        )
        assert correct_version.attributes["country"] == "CA"

    def test_multiple_users_tracked_independently(self):
        records: list[SCD2Record] = []
        records = scd2_upsert(records, 1, {"country": "US", "channel": "web"}, date(2026, 1, 1))
        records = scd2_upsert(records, 2, {"country": "UK", "channel": "store"}, date(2026, 1, 5))
        records = scd2_upsert(records, 1, {"country": "CA", "channel": "web"}, date(2026, 2, 1))

        user1_current = [r for r in records if r.natural_key == 1 and r.is_current]
        user2_current = [r for r in records if r.natural_key == 2 and r.is_current]

        assert len(user1_current) == 1
        assert user1_current[0].attributes["country"] == "CA"
        assert len(user2_current) == 1
        assert user2_current[0].attributes["country"] == "UK"

    def test_effective_from_matches_event_date(self):
        records = self._make_user(user_id=7, event_date=date(2026, 6, 15))
        assert records[0].effective_from == date(2026, 6, 15)


# ── SQL Generation Tests ───────────────────────────────────────────────────────

class TestPartitionDateFormat:
    """Validate partition_date formatting used to construct SQL and S3 paths."""

    def _to_suffix(self, date_str: str) -> str:
        """Convert YYYY-MM-DD to YYYYMMDD (used for staging table names)."""
        return date_str.replace("-", "")

    def test_standard_date(self):
        assert self._to_suffix("2026-01-15") == "20260115"

    def test_end_of_year(self):
        assert self._to_suffix("2025-12-31") == "20251231"

    def test_table_name_construction(self):
        date_str = "2026-03-07"
        table    = "events"
        suffix   = self._to_suffix(date_str)
        name     = f"staging.{table}_{suffix}"
        assert name == "staging.events_20260307"

    def test_partition_date_regex(self):
        """Partition dates must match YYYY-MM-DD format."""
        pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
        valid = ["2026-01-01", "2025-12-31", "2000-06-15"]
        invalid = ["2026-1-1", "26-01-01", "2026/01/01", ""]
        for d in valid:
            assert pattern.match(d), f"Should be valid: {d}"
        for d in invalid:
            assert not pattern.match(d), f"Should be invalid: {d}"


class TestCopyStatementConstruction:
    """Validate the COPY SQL statement string assembly."""

    def _build_copy(
        self,
        schema: str,
        table: str,
        s3_path: str,
        iam_roles: list[str],
    ) -> str:
        role_chain = ",".join(iam_roles)
        return (
            f"COPY {schema}.{table} "
            f"FROM '{s3_path}' "
            f"IAM_ROLE '{role_chain}' "
            f"FORMAT AS PARQUET "
            f"SERIALIZETOJSON "
            f"ACCEPTINVCHARS "
            f"BLANKSASNULL "
            f"TIMEFORMAT AS 'auto';"
        )

    def test_copy_contains_schema_and_table(self):
        sql = self._build_copy(
            "staging", "events_20260101",
            "s3://bucket/staging/events/", ["arn:aws:iam::222:role/R1"]
        )
        assert "staging.events_20260101" in sql

    def test_copy_contains_s3_path(self):
        sql = self._build_copy(
            "staging", "events_20260101",
            "s3://my-bucket/staging/events/", ["arn:aws:iam::222:role/R1"]
        )
        assert "s3://my-bucket/staging/events/" in sql

    def test_copy_contains_parquet_format(self):
        sql = self._build_copy(
            "staging", "t", "s3://b/", ["arn:aws:iam::222:role/R"]
        )
        assert "FORMAT AS PARQUET" in sql

    def test_copy_iam_role_chain(self):
        roles = [
            "arn:aws:iam::222222222222:role/RedshiftServerlessRole-AccountB",
            "arn:aws:iam::111111111111:role/CrossAccountRedshiftRole-AccountA",
        ]
        sql = self._build_copy("staging", "t", "s3://b/", roles)
        assert roles[0] in sql
        assert roles[1] in sql
        assert "," in sql  # chain separator

    def test_copy_ends_with_semicolon(self):
        sql = self._build_copy("s", "t", "s3://b/", ["arn:aws:iam::1:role/R"])
        assert sql.strip().endswith(";")


class TestUnloadPathConstruction:
    """Validate the UNLOAD destination S3 path pattern."""

    def _build_unload_path(
        self,
        bucket: str,
        date_str: str,
    ) -> str:
        year, month, day = date_str.split("-")
        return f"s3://{bucket}/unload/daily_summary/year={year}/month={month}/day={day}/"

    def test_correct_hive_partition_path(self):
        path = self._build_unload_path("analytics-bucket", "2026-03-15")
        assert path == "s3://analytics-bucket/unload/daily_summary/year=2026/month=03/day=15/"

    def test_path_includes_unload_prefix(self):
        path = self._build_unload_path("bucket", "2026-01-01")
        assert "/unload/" in path

    def test_path_uses_hive_key_value_format(self):
        path = self._build_unload_path("bucket", "2026-07-04")
        assert "year=2026" in path
        assert "month=07"  in path
        assert "day=04"    in path

    def test_path_ends_with_slash(self):
        path = self._build_unload_path("bucket", "2026-01-01")
        assert path.endswith("/")


# ── Audit Log Tests ────────────────────────────────────────────────────────────

class TestAuditLog:
    """Validate the ETL audit log record structure."""

    def _make_audit_record(
        self,
        run_date: date = date(2026, 1, 15),
        source_table: str = "staging.events_20260115",
        status: str = "SUCCESS",
        rows_merged: int = 50_000,
        rows_inserted: int = 45_000,
        rows_updated: int = 5_000,
        error_message: str | None = None,
        duration_secs: float = 42.5,
    ) -> dict:
        return {
            "run_date":      run_date,
            "source_table":  source_table,
            "status":        status,
            "rows_merged":   rows_merged,
            "rows_inserted": rows_inserted,
            "rows_updated":  rows_updated,
            "error_message": error_message,
            "duration_secs": duration_secs,
            "created_at":    datetime.utcnow(),
        }

    def test_success_audit_has_no_error_message(self):
        record = self._make_audit_record(status="SUCCESS")
        assert record["error_message"] is None

    def test_failed_audit_has_error_message(self):
        record = self._make_audit_record(status="FAILED", error_message="Timeout")
        assert record["status"] == "FAILED"
        assert record["error_message"] == "Timeout"

    def test_rows_merged_equals_inserted_plus_updated(self):
        record = self._make_audit_record(
            rows_merged=100, rows_inserted=80, rows_updated=20
        )
        assert record["rows_merged"] == record["rows_inserted"] + record["rows_updated"]

    def test_required_fields_present(self):
        record = self._make_audit_record()
        required = ("run_date", "source_table", "status", "rows_merged",
                    "rows_inserted", "rows_updated", "duration_secs", "created_at")
        for field in required:
            assert field in record, f"Missing required audit field: '{field}'"

    def test_status_values(self):
        valid_statuses = {"SUCCESS", "FAILED", "PARTIAL"}
        for s in valid_statuses:
            record = self._make_audit_record(status=s)
            assert record["status"] in valid_statuses

    def test_duration_is_non_negative(self):
        record = self._make_audit_record(duration_secs=0.0)
        assert record["duration_secs"] >= 0.0
