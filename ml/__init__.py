"""Trained models over feature sets: specs, walk-forward splits and evaluation.

Design: ``project/design/xgboost-model.md``. Read-only: nothing here writes to
the database, and nothing here places or suggests orders.
"""

from ml.evaluate import evaluate
from ml.predict import predict_latest
from ml.spec import MODELS, ModelSpec
from ml.walk_forward import Fold, walk_forward

__all__ = ["Fold", "MODELS", "ModelSpec", "evaluate", "predict_latest", "walk_forward"]
