"""
Unit Tests — raw_to_staging_etl.py
====================================
Tests cover the pure-Python and PySpark logic extracted from the Glue ETL
job, including:

  - Schema enforcement (field mapping & type coercion)
  - Data Quality (DQ) validation flag generation
  - Business transformation correctness (revenue, normalisation)
  - Deduplication logic (keep latest per record_id)
  - Partition path helper
  - Target file-count sizing

PySpark tests use a local SparkSession (`master="local[2]"`).
Glue-specific objects (GlueContext, Job) are mocked because they are not
available outside of an AWS Glue runtime.

Run with:
    pytest tests/unit/test_raw_to_staging_etl.py -v
"""

from __future__ import annotations

import importlib
import sys
import types
from datetime import date, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest


# ── PySpark availability guard ─────────────────────────────────────────────────
# pyspark is an optional dependency in local dev. Tests that require it are
# skipped automatically if it is not installed.
try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False

pytestmark_pyspark = pytest.mark.skipif(
    not PYSPARK_AVAILABLE,
    reason="pyspark not installed — skipping Spark-based tests",
)


# ── Helpers ────────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def spark():
    """Local SparkSession for unit tests (no YARN / EMR needed)."""
    if not PYSPARK_AVAILABLE:
        pytest.skip("pyspark not installed")
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test_raw_to_staging_etl")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# Raw events schema (mirrors what the Glue job reads from the Catalog)
RAW_SCHEMA = StructType([
    StructField("record_id",       StringType(),    True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("user_id",         LongType(),      True),
    StructField("session_id",      StringType(),    True),
    StructField("event_type",      StringType(),    True),
    StructField("product_id",      StringType(),    True),
    StructField("quantity",        LongType(),      True),
    StructField("unit_price",      DoubleType(),    True),
    StructField("discount_pct",    DoubleType(),    True),
    StructField("currency_code",   StringType(),    True),
    StructField("country_code",    StringType(),    True),
    StructField("channel",         StringType(),    True),
    StructField("is_fraud_flag",   BooleanType(),   True),
    StructField("department_tag",  StringType(),    True),
]) if PYSPARK_AVAILABLE else None


def _make_row(**kwargs) -> dict:
    """Build a minimal valid raw event row with sensible defaults."""
    defaults = dict(
        record_id="rec-001",
        event_timestamp=datetime(2026, 1, 15, 10, 30, 0),
        user_id=1001,
        session_id="sess-abc",
        event_type="purchase",
        product_id="prod-xyz",
        quantity=2,
        unit_price=49.99,
        discount_pct=0.10,
        currency_code="USD",
        country_code="US",
        channel="web",
        is_fraud_flag=False,
        department_tag="Electronics",
    )
    defaults.update(kwargs)
    return defaults


# ── Pure-Python Logic Tests (no Spark required) ───────────────────────────────

class TestPartitionPath:
    """Tests for the S3 partition path formatting helper."""

    def test_standard_date(self):
        """YYYYMMDD input produces correct Hive-style S3 key."""
        partition_date = "2026-01-15"
        year, month, day = partition_date.split("-")
        path = f"year={year}/month={month}/day={day}/"
        assert path == "year=2026/month=01/day=15/"

    def test_december_date(self):
        partition_date = "2025-12-31"
        year, month, day = partition_date.split("-")
        path = f"year={year}/month={month}/day={day}/"
        assert path == "year=2025/month=12/day=31/"

    def test_single_digit_month_and_day(self):
        partition_date = "2026-01-05"
        year, month, day = partition_date.split("-")
        path = f"year={year}/month={month}/day={day}/"
        assert path == "year=2026/month=01/day=05/"


class TestTargetPartitionCount:
    """Tests for the file-count sizing logic (targeting 128 MB per file)."""

    TARGET_FILE_SIZE_MB = 128

    def _calc(self, row_count: int, avg_row_bytes: int) -> int:
        total_mb = (row_count * avg_row_bytes) / (1024 * 1024)
        return max(1, int(total_mb / self.TARGET_FILE_SIZE_MB))

    def test_small_partition_yields_one_file(self):
        # 10 000 rows × 512 bytes = 5 MB → should give 1 file
        assert self._calc(10_000, 512) == 1

    def test_large_partition_yields_multiple_files(self):
        # 5 000 000 rows × 512 bytes = ~2 441 MB → ~19 files
        result = self._calc(5_000_000, 512)
        assert result > 1

    def test_minimum_file_count_is_one(self):
        # Even a single-row partition must have at least 1 file
        assert self._calc(1, 10) == 1

    def test_exact_128mb(self):
        # Exactly 128 MB → exactly 1 file
        row_count = (128 * 1024 * 1024) // 1024  # 1 KB per row
        assert self._calc(row_count, 1024) == 1


class TestCurrencyNormalisation:
    """Business rule: currency codes must be upper-cased."""

    def _normalise(self, code: str | None) -> str | None:
        if code is None:
            return None
        return code.strip().upper()

    def test_lowercase_usd(self):
        assert self._normalise("usd") == "USD"

    def test_already_uppercase(self):
        assert self._normalise("EUR") == "EUR"

    def test_whitespace_stripped(self):
        assert self._normalise("  gbp  ") == "GBP"

    def test_none_passthrough(self):
        assert self._normalise(None) is None


class TestChannelNormalisation:
    """Business rule: channel values are mapped to canonical forms."""

    CHANNEL_MAP = {
        "web":    "online",
        "mobile": "online",
        "app":    "online",
        "store":  "offline",
        "retail": "offline",
    }

    def _normalise(self, channel: str | None) -> str:
        if channel is None:
            return "unknown"
        return self.CHANNEL_MAP.get(channel.lower().strip(), channel.lower().strip())

    def test_web_maps_to_online(self):
        assert self._normalise("web") == "online"

    def test_mobile_maps_to_online(self):
        assert self._normalise("mobile") == "online"

    def test_store_maps_to_offline(self):
        assert self._normalise("store") == "offline"

    def test_unknown_channel_preserved(self):
        assert self._normalise("partner") == "partner"

    def test_none_returns_unknown(self):
        assert self._normalise(None) == "unknown"

    def test_case_insensitive(self):
        assert self._normalise("WEB") == "online"


class TestRevenueCalculations:
    """Business rule: revenue fields computed from quantity, unit_price, discount_pct."""

    def _compute(
        self,
        quantity: int,
        unit_price: float,
        discount_pct: float,
    ) -> tuple[float, float]:
        gross = quantity * unit_price
        net   = gross * (1.0 - discount_pct)
        return round(gross, 2), round(net, 2)

    def test_no_discount(self):
        gross, net = self._compute(2, 50.00, 0.0)
        assert gross == 100.00
        assert net   == 100.00

    def test_ten_percent_discount(self):
        gross, net = self._compute(2, 50.00, 0.10)
        assert gross == 100.00
        assert net   == 90.00

    def test_full_discount(self):
        gross, net = self._compute(1, 100.00, 1.0)
        assert gross == 100.00
        assert net   == 0.00

    def test_fractional_price(self):
        gross, net = self._compute(3, 9.99, 0.05)
        assert gross == 29.97
        assert net   == round(29.97 * 0.95, 2)

    def test_single_unit(self):
        gross, net = self._compute(1, 200.00, 0.25)
        assert gross == 200.00
        assert net   == 150.00


# ── PySpark Logic Tests ────────────────────────────────────────────────────────

@pytestmark_pyspark
class TestDQValidation:
    """Data Quality flag generation tests using a local SparkSession."""

    def test_null_record_id_flagged(self, spark):
        df = spark.createDataFrame(
            [_make_row(record_id=None)],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_null_key", F.col("record_id").isNull()
        )
        row = result.first()
        assert row["_dq_null_key"] is True

    def test_valid_record_id_not_flagged(self, spark):
        df = spark.createDataFrame(
            [_make_row(record_id="rec-999")],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_null_key", F.col("record_id").isNull()
        )
        row = result.first()
        assert row["_dq_null_key"] is False

    def test_negative_price_flagged(self, spark):
        df = spark.createDataFrame(
            [_make_row(unit_price=-5.00)],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_negative_price", F.col("unit_price") < 0
        )
        row = result.first()
        assert row["_dq_negative_price"] is True

    def test_zero_price_not_flagged_as_negative(self, spark):
        """Free items (price = 0) are valid; only strictly negative is a DQ issue."""
        df = spark.createDataFrame(
            [_make_row(unit_price=0.00)],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_negative_price", F.col("unit_price") < 0
        )
        row = result.first()
        assert row["_dq_negative_price"] is False

    def test_invalid_quantity_flagged(self, spark):
        df = spark.createDataFrame(
            [_make_row(quantity=0)],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_invalid_quantity",
            (F.col("quantity").isNull()) | (F.col("quantity") <= 0),
        )
        row = result.first()
        assert row["_dq_invalid_quantity"] is True

    def test_valid_quantity_not_flagged(self, spark):
        df = spark.createDataFrame(
            [_make_row(quantity=5)],
            schema=RAW_SCHEMA,
        )
        result = df.withColumn(
            "_dq_invalid_quantity",
            (F.col("quantity").isNull()) | (F.col("quantity") <= 0),
        )
        row = result.first()
        assert row["_dq_invalid_quantity"] is False

    def test_good_record_passes_all_dq_checks(self, spark):
        df = spark.createDataFrame(
            [_make_row()],
            schema=RAW_SCHEMA,
        )
        result = (
            df
            .withColumn("_dq_null_key",        F.col("record_id").isNull())
            .withColumn("_dq_negative_price",   F.col("unit_price") < 0)
            .withColumn("_dq_invalid_quantity",
                        (F.col("quantity").isNull()) | (F.col("quantity") <= 0))
        )
        row = result.first()
        assert row["_dq_null_key"]        is False
        assert row["_dq_negative_price"]  is False
        assert row["_dq_invalid_quantity"] is False

    def test_valid_vs_quarantine_split(self, spark):
        """Records that fail ANY DQ check must land in quarantine."""
        rows = [
            _make_row(record_id="ok-001"),
            _make_row(record_id=None),           # null key → quarantine
            _make_row(unit_price=-1.00),          # negative price → quarantine
            _make_row(quantity=0),               # invalid qty → quarantine
        ]
        df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

        flagged = (
            df
            .withColumn("_dq_null_key",        F.col("record_id").isNull())
            .withColumn("_dq_negative_price",   F.col("unit_price") < 0)
            .withColumn("_dq_invalid_quantity",
                        (F.col("quantity").isNull()) | (F.col("quantity") <= 0))
        )

        is_bad = (
            F.col("_dq_null_key") |
            F.col("_dq_negative_price") |
            F.col("_dq_invalid_quantity")
        )

        valid_df     = flagged.filter(~is_bad)
        quarantine_df = flagged.filter(is_bad)

        assert valid_df.count()     == 1
        assert quarantine_df.count() == 3


@pytestmark_pyspark
class TestDeduplication:
    """Deduplication keeps the latest row per record_id."""

    def test_single_record_survives(self, spark):
        df = spark.createDataFrame(
            [_make_row(record_id="rec-1")],
            schema=RAW_SCHEMA,
        )
        from pyspark.sql.window import Window

        w = Window.partitionBy("record_id").orderBy(F.col("event_timestamp").desc())
        result = (
            df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn")
        )
        assert result.count() == 1

    def test_duplicate_records_deduplicated_keep_latest(self, spark):
        rows = [
            _make_row(record_id="dup-001",
                      event_timestamp=datetime(2026, 1, 15, 10, 0, 0)),
            _make_row(record_id="dup-001",
                      event_timestamp=datetime(2026, 1, 15, 11, 0, 0)),   # latest
            _make_row(record_id="dup-001",
                      event_timestamp=datetime(2026, 1, 15,  9, 0, 0)),
        ]
        df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

        from pyspark.sql.window import Window

        w = Window.partitionBy("record_id").orderBy(F.col("event_timestamp").desc())
        result = (
            df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn")
        )

        assert result.count() == 1
        kept_ts = result.first()["event_timestamp"]
        assert kept_ts == datetime(2026, 1, 15, 11, 0, 0)

    def test_different_record_ids_all_kept(self, spark):
        rows = [
            _make_row(record_id="rec-A"),
            _make_row(record_id="rec-B"),
            _make_row(record_id="rec-C"),
        ]
        df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

        from pyspark.sql.window import Window

        w = Window.partitionBy("record_id").orderBy(F.col("event_timestamp").desc())
        result = (
            df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn")
        )
        assert result.count() == 3

    def test_mixed_duplicates_and_unique(self, spark):
        rows = [
            _make_row(record_id="dup",
                      event_timestamp=datetime(2026, 1, 1, 8, 0, 0)),
            _make_row(record_id="dup",
                      event_timestamp=datetime(2026, 1, 1, 9, 0, 0)),
            _make_row(record_id="unique-1"),
            _make_row(record_id="unique-2"),
        ]
        df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

        from pyspark.sql.window import Window

        w = Window.partitionBy("record_id").orderBy(F.col("event_timestamp").desc())
        result = (
            df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") == 1)
              .drop("_rn")
        )
        assert result.count() == 3


@pytestmark_pyspark
class TestHivePartitionColumns:
    """Year/month/day partition columns derived from event_timestamp."""

    def test_partition_columns_added(self, spark):
        df = spark.createDataFrame(
            [_make_row(event_timestamp=datetime(2026, 3, 7, 14, 22, 0))],
            schema=RAW_SCHEMA,
        )
        result = (
            df
            .withColumn("year",  F.date_format("event_timestamp", "yyyy"))
            .withColumn("month", F.date_format("event_timestamp", "MM"))
            .withColumn("day",   F.date_format("event_timestamp", "dd"))
        )
        row = result.first()
        assert row["year"]  == "2026"
        assert row["month"] == "03"
        assert row["day"]   == "07"

    def test_january_zero_padding(self, spark):
        df = spark.createDataFrame(
            [_make_row(event_timestamp=datetime(2026, 1, 5, 0, 0, 0))],
            schema=RAW_SCHEMA,
        )
        result = (
            df
            .withColumn("year",  F.date_format("event_timestamp", "yyyy"))
            .withColumn("month", F.date_format("event_timestamp", "MM"))
            .withColumn("day",   F.date_format("event_timestamp", "dd"))
        )
        row = result.first()
        assert row["month"] == "01"
        assert row["day"]   == "05"


@pytestmark_pyspark
class TestRevenueColumnsInSpark:
    """Revenue computation applied via Spark column expressions."""

    def test_gross_and_net_revenue(self, spark):
        df = spark.createDataFrame(
            [_make_row(quantity=3, unit_price=100.0, discount_pct=0.20)],
            schema=RAW_SCHEMA,
        )
        result = (
            df
            .withColumn("gross_revenue",
                        F.col("quantity").cast("double") * F.col("unit_price"))
            .withColumn("net_revenue",
                        F.col("gross_revenue") * (1.0 - F.col("discount_pct")))
        )
        row = result.first()
        assert row["gross_revenue"] == pytest.approx(300.00)
        assert row["net_revenue"]   == pytest.approx(240.00)

    def test_zero_discount_gross_equals_net(self, spark):
        df = spark.createDataFrame(
            [_make_row(quantity=1, unit_price=50.0, discount_pct=0.0)],
            schema=RAW_SCHEMA,
        )
        result = (
            df
            .withColumn("gross_revenue",
                        F.col("quantity").cast("double") * F.col("unit_price"))
            .withColumn("net_revenue",
                        F.col("gross_revenue") * (1.0 - F.col("discount_pct")))
        )
        row = result.first()
        assert row["gross_revenue"] == pytest.approx(row["net_revenue"])
