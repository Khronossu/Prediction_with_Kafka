"""
ML inference module.

The model is loaded once at job startup and broadcast to all executors.
The predict_udf is then applied per micro-batch row.
"""

from __future__ import annotations

import os

import joblib
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import StringType

MODEL_PATH = os.getenv("MODEL_PATH", "/models/classifier.pkl")


def load_and_broadcast(spark: SparkSession):
    """Load model from disk and broadcast to executors. Call once at startup."""
    model = joblib.load(MODEL_PATH)
    return spark.sparkContext.broadcast(model)


def make_predict_udf(bc_model):
    """
    Returns a UDF that classifies a session based on its aggregated features.
    The broadcast variable is captured in the closure — never reloaded per row.
    """

    @udf(StringType())
    def predict_udf(
        event_count: int,
        avg_time_on_page_ms: float,
        avg_scroll_depth: float,
        stddev_time_on_page: float,
        unique_pages: int,
        unique_categories: int,
        max_scroll_depth: float,
    ) -> str:
        if any(v is None for v in [event_count, avg_time_on_page_ms, avg_scroll_depth]):
            return "unknown"
        features = [[
            event_count or 0,
            avg_time_on_page_ms or 0.0,
            avg_scroll_depth or 0.0,
            stddev_time_on_page or 0.0,
            unique_pages or 0,
            unique_categories or 0,
            max_scroll_depth or 0.0,
        ]]
        return str(bc_model.value.predict(features)[0])

    return predict_udf


def apply_inference(features_df: DataFrame, predict_udf) -> DataFrame:
    """Add a `prediction` column to the features DataFrame."""
    return features_df.withColumn(
        "prediction",
        predict_udf(
            col("event_count"),
            col("avg_time_on_page_ms"),
            col("avg_scroll_depth"),
            col("stddev_time_on_page"),
            col("unique_pages"),
            col("unique_categories"),
            col("max_scroll_depth"),
        ),
    )
