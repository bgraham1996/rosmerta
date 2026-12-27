"""Today's predictions from a ``ModelSpec`` trained on everything known so far."""

import numpy as np
import pandas as pd

from features import FeatureData, build
from features.targets import target_panel
from ml.evaluate import _predict, _training_target


def predict_latest(spec, source):
    """One row per stock: ``date`` (its last bar), ``prediction``, ``percentile``
    across the universe and, for a yes/no target, ``own_rate``: how often it
    happened over the stock's whole history.

    Rows whose forward window is still open can't be trained on, so they aren't.
    A stock with none of the features has no prediction, rather than a typical
    one. How far to trust the numbers is ``ml.evaluate``'s job.
    """
    if spec.feature_set.rows != "daily" or spec.target.timeframe != "daily":
        raise ValueError("Only daily rows and daily targets can be predicted so far")
    matrix, _ = build(None, spec.feature_set, source=source)
    target = target_panel(spec.target, FeatureData(source, "daily"))
    dates = matrix.index.get_level_values("date")
    y = target.stack().rename_axis(["date", "symbol"]).reindex(matrix.index)
    known = y.notna().to_numpy()
    if not known.any():
        raise ValueError(f"Not enough history to train on {spec.target.key}")
    rows = dates.isin(dates[known].unique().sort_values()[::-1][::spec.row_step]) & known
    model = spec.estimator().fit(
        matrix[rows].to_numpy(),
        (_training_target(y[rows]) if spec.rank_target else y[rows]).to_numpy())
    last = matrix.groupby(level="symbol").tail(1)
    out = pd.DataFrame({"date": last.index.get_level_values("date"),
                        "prediction": _predict(model, last.to_numpy(), spec.kind)},
                       index=last.index.get_level_values("symbol")).sort_index()
    empty = last.isna().all(axis=1).droplevel("date")
    out["prediction"] = out["prediction"].astype(float).mask(empty.reindex(out.index), np.nan)
    out["percentile"] = out["prediction"].rank(pct=True)
    if spec.kind == "binary":
        out["own_rate"] = target.mean().reindex(out.index)
    return out
