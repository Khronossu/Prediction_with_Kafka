"""Session feature extraction via 10-minute tumbling windows."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    approx_count_distinct,
    avg,
    col,
    count,
    max,
    stddev,
    window,
)


def extract_features(parsed: DataFrame) -> DataFrame:
    """
    Aggregate per-session features over a 10-minute tumbling window.

    Args:
        parsed: Streaming DataFrame with watermark already set.

    Returns:
        Streaming DataFrame with one row per (session_id, window).
    """
    return (
        parsed
        .withWatermark("timestamp", "2 minutes")
        .groupBy(
            window(col("timestamp"), "10 minutes"),
            col("session_id"),
        )
        .agg(
            count("*").alias("event_count"),
            avg("time_on_page_ms").alias("avg_time_on_page_ms"),
            avg("scroll_depth_pct").alias("avg_scroll_depth"),
            max("scroll_depth_pct").alias("max_scroll_depth"),
            approx_count_distinct("page").alias("unique_pages"),
            approx_count_distinct("page_category").alias("unique_categories"),
            stddev("time_on_page_ms").alias("stddev_time"),
        )
        .select(
            col("session_id"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_count"),
            col("avg_time_on_page_ms"),
            col("avg_scroll_depth"),
            col("max_scroll_depth"),
            col("unique_pages"),
            col("unique_categories"),
            col("stddev_time"),
        )
    )
