"""
Inference tests — model loads, predict returns expected labels.
No Kafka or Spark dependency needed.
"""

import sys
from pathlib import Path

import numpy as np
import pytest

# Allow running before model is trained (skip gracefully)
joblib = pytest.importorskip("joblib")
sklearn = pytest.importorskip("sklearn")

MODEL_PATH = Path(__file__).parent.parent / "spark" / "models" / "classifier.pkl"

HUMAN_SAMPLE = [[10, 5000.0, 0.6, 1200.0, 5, 2, 0.85]]   # realistic human
BOT_SAMPLE   = [[80, 150.0,  0.02, 20.0,  2, 1, 0.03]]   # obvious bot


@pytest.fixture(scope="module")
def model():
    if not MODEL_PATH.exists():
        pytest.skip(f"Model not found at {MODEL_PATH}. Run train_offline.py first.")
    return joblib.load(MODEL_PATH)


class TestModelLoads:
    def test_model_file_exists(self):
        if not MODEL_PATH.exists():
            pytest.skip("Model not trained yet.")
        assert MODEL_PATH.stat().st_size > 0

    def test_model_has_predict_method(self, model):
        assert hasattr(model, "predict")

    def test_model_has_predict_proba(self, model):
        assert hasattr(model, "predict_proba")


class TestModelPredictions:
    def test_predicts_human_for_human_session(self, model):
        pred = model.predict(HUMAN_SAMPLE)
        assert pred[0] == "human", f"Expected 'human', got '{pred[0]}'"

    def test_predicts_bot_for_bot_session(self, model):
        pred = model.predict(BOT_SAMPLE)
        assert pred[0] == "bot", f"Expected 'bot', got '{pred[0]}'"

    def test_predict_returns_string(self, model):
        pred = model.predict(HUMAN_SAMPLE)
        assert isinstance(pred[0], str)

    def test_predict_label_in_valid_set(self, model):
        valid_labels = {"human", "bot"}
        for sample in [HUMAN_SAMPLE, BOT_SAMPLE]:
            pred = model.predict(sample)
            assert pred[0] in valid_labels

    def test_predict_proba_sums_to_one(self, model):
        proba = model.predict_proba(HUMAN_SAMPLE)
        assert abs(proba[0].sum() - 1.0) < 1e-6

    def test_batch_predict(self, model):
        batch = HUMAN_SAMPLE * 5 + BOT_SAMPLE * 5
        preds = model.predict(batch)
        assert len(preds) == 10

    def test_human_proba_high_for_human_session(self, model):
        """Human session should have > 70% probability of being human."""
        classes = list(model.classes_)
        human_idx = classes.index("human")
        proba = model.predict_proba(HUMAN_SAMPLE)[0]
        assert proba[human_idx] > 0.7, f"Human probability too low: {proba[human_idx]:.2f}"

    def test_bot_proba_high_for_bot_session(self, model):
        """Bot session should have > 70% probability of being bot."""
        classes = list(model.classes_)
        bot_idx = classes.index("bot")
        proba = model.predict_proba(BOT_SAMPLE)[0]
        assert proba[bot_idx] > 0.7, f"Bot probability too low: {proba[bot_idx]:.2f}"
