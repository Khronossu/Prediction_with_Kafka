"""
Offline model training script.

Generates synthetic labeled session data, trains a RandomForestClassifier
for bot detection, evaluates on a held-out split, and serializes with joblib.

Usage:
    python spark/models/train_offline.py

Output:
    spark/models/classifier.pkl
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline

RANDOM_SEED = 42
OUTPUT_PATH = Path(__file__).parent / "classifier.pkl"
N_HUMAN_SESSIONS = 5000
N_BOT_SESSIONS = 1000

# Feature columns (must match inference.py predict_udf argument order)
FEATURE_NAMES = [
    "event_count",
    "avg_time_on_page_ms",
    "avg_scroll_depth",
    "stddev_time_on_page",
    "unique_pages",
    "unique_categories",
    "max_scroll_depth",
]


def generate_human_sessions(n: int, rng: np.random.Generator) -> np.ndarray:
    """Realistic human session features."""
    event_count         = rng.integers(3, 30, n).astype(float)
    avg_time            = np.exp(rng.normal(8.0, 1.2, n))          # lognormal ~ms
    avg_scroll          = rng.beta(2.0, 3.0, n)
    stddev_time         = np.exp(rng.normal(7.5, 1.0, n))
    unique_pages        = rng.integers(2, 15, n).astype(float)
    unique_categories   = rng.integers(1, 5, n).astype(float)
    max_scroll          = np.clip(avg_scroll + rng.uniform(0.0, 0.3, n), 0.0, 1.0)
    return np.column_stack([event_count, avg_time, avg_scroll, stddev_time,
                            unique_pages, unique_categories, max_scroll])


def generate_bot_sessions(n: int, rng: np.random.Generator) -> np.ndarray:
    """Bot session features — fast, shallow, repetitive."""
    event_count         = rng.integers(20, 200, n).astype(float)   # high volume
    avg_time            = rng.uniform(50, 300, n)                   # very short
    avg_scroll          = rng.uniform(0.0, 0.05, n)                 # no scroll
    stddev_time         = rng.uniform(0, 50, n)                     # very consistent
    unique_pages        = rng.integers(1, 4, n).astype(float)       # few unique pages
    unique_categories   = rng.integers(1, 2, n).astype(float)
    max_scroll          = rng.uniform(0.0, 0.08, n)
    return np.column_stack([event_count, avg_time, avg_scroll, stddev_time,
                            unique_pages, unique_categories, max_scroll])


def main():
    rng = np.random.default_rng(RANDOM_SEED)

    print("Generating synthetic training data...")
    human_X = generate_human_sessions(N_HUMAN_SESSIONS, rng)
    bot_X   = generate_bot_sessions(N_BOT_SESSIONS, rng)

    X = np.vstack([human_X, bot_X])
    y = np.array(["human"] * N_HUMAN_SESSIONS + ["bot"] * N_BOT_SESSIONS)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=RANDOM_SEED, stratify=y
    )

    print(f"Train: {len(X_train)} samples  |  Test: {len(X_test)} samples")

    model = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", RandomForestClassifier(
            n_estimators=100,
            max_depth=10,
            random_state=RANDOM_SEED,
            n_jobs=-1,
        )),
    ])

    print("Training RandomForestClassifier...")
    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    print("\nClassification Report:")
    print(classification_report(y_test, y_pred, target_names=["bot", "human"]))

    joblib.dump(model, OUTPUT_PATH)
    print(f"\nModel saved to: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
