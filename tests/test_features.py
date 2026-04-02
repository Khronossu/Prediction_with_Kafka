"""
Feature extraction tests using static DataFrames — no Kafka dependency.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark", reason="PySpark not installed")

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.insert(0, str(Path(__file__).parent.parent / "spark" / "jobs"))
from features import extract_features


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-features")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


SCHEMA = StructType([
    StructField("session_id",       StringType(),   True),
    StructField("timestamp",        TimestampType(), True),
    StructField("page",             StringType(),   True),
    StructField("page_category",    StringType(),   True),
    StructField("time_on_page_ms",  IntegerType(),  True),
    StructField("scroll_depth_pct", FloatType(),    True),
    StructField("event_type",       StringType(),   True),
])


def _ts(minute: int) -> datetime:
    """Return a timestamp within the same 10-minute window."""
    return datetime(2024, 1, 15, 10, minute, 0, tzinfo=timezone.utc)


class TestExtractFeatures:
    def _make_df(self, spark, rows):
        return spark.createDataFrame(rows, schema=SCHEMA)

    def test_event_count(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "electronics", 3000, 0.5, "pageview"),
            ("sess-1", _ts(1), "/p2", "electronics", 2000, 0.6, "click"),
            ("sess-1", _ts(2), "/p3", "electronics", 1000, 0.7, "click"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert len(result) == 1
        assert result[0]["event_count"] == 3

    def test_avg_time_on_page(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.5, "pageview"),
            ("sess-1", _ts(1), "/p2", "cat", 3000, 0.5, "click"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert abs(result[0]["avg_time_on_page_ms"] - 2000.0) < 0.01

    def test_unique_pages(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.5, "pageview"),
            ("sess-1", _ts(1), "/p1", "cat", 1000, 0.5, "click"),   # duplicate
            ("sess-1", _ts(2), "/p2", "cat", 1000, 0.5, "click"),
            ("sess-1", _ts(3), "/p3", "cat", 1000, 0.5, "click"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert result[0]["unique_pages"] == 3

    def test_unique_categories(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "electronics", 1000, 0.5, "pageview"),
            ("sess-1", _ts(1), "/p2", "clothing",    1000, 0.5, "click"),
            ("sess-1", _ts(2), "/p3", "clothing",    1000, 0.5, "click"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert result[0]["unique_categories"] == 2

    def test_max_scroll_depth(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.3, "pageview"),
            ("sess-1", _ts(1), "/p2", "cat", 1000, 0.9, "click"),
            ("sess-1", _ts(2), "/p3", "cat", 1000, 0.5, "click"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert abs(result[0]["max_scroll_depth"] - 0.9) < 0.01

    def test_separate_sessions_separate_rows(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.5, "pageview"),
            ("sess-2", _ts(1), "/p2", "cat", 2000, 0.6, "pageview"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert len(result) == 2
        session_ids = {r["session_id"] for r in result}
        assert session_ids == {"sess-1", "sess-2"}

    def test_window_start_and_end_present(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.5, "pageview"),
        ]
        df = self._make_df(spark, rows)
        result = extract_features(df).collect()
        assert result[0]["window_start"] is not None
        assert result[0]["window_end"] is not None

    def test_output_columns(self, spark):
        rows = [
            ("sess-1", _ts(0), "/p1", "cat", 1000, 0.5, "pageview"),
        ]
        df = self._make_df(spark, rows)
        result_df = extract_features(df)
        expected_cols = {
            "session_id", "window_start", "window_end",
            "event_count", "avg_time_on_page_ms", "avg_scroll_depth",
            "max_scroll_depth", "unique_pages", "unique_categories",
            "stddev_time_on_page",
        }
        assert expected_cols.issubset(set(result_df.columns))
