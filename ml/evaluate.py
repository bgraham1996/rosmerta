"""Walk-forward evaluation of a ``ModelSpec`` against simple baselines.

Every prediction comes from a model that saw only data whose forward window had
ended before that test block. The model and the baselines are then ranked on the
same month-ends and the same stocks, with ``price_models.backtest``.
"""

from dataclasses import dataclass

import numpy as np
import pandas as pd

from features import FeatureData, build
from features.targets import target_panel
from ml.walk_forward import walk_forward
from price_models import backtest as bt
from price_models import valuation_score as vs

#: Signals from the valuation score that a model has to beat.
BASELINES = {"valuation score": "score", "momentum pillar": "momentum_score"}


@dataclass
class Evaluation:
    spec: object
    predictions: pd.DataFrame       # date × symbol, out of sample
    summary: pd.DataFrame           # one row per signal
    by_date: pd.DataFrame           # month-end × signal: rank IC
    by_bucket: pd.DataFrame         # the model's quintiles
    importance: pd.Series           # mean share per feature over folds (xgb only)
    folds: list


def _training_target(y):
    return y.groupby(level="date").rank(pct=True) - 0.5


def predict_walk_forward(spec, matrix, target):
    """``(date × symbol predictions, importance, folds)``, all out of sample."""
    dates = matrix.index.get_level_values("date")
    folds = walk_forward(dates.unique().sort_values(), spec.target.horizon,
                         spec.first_test, spec.test_months)
    if not folds:
        raise ValueError(f"No data on or after the first test date, {spec.first_test}")
    y = target.stack().rename_axis(["date", "symbol"]).reindex(matrix.index)
    out, gains = [], []
    for fold in folds:
        # Counted back from the newest usable day, so none of it is wasted
        rows = dates.isin(fold.train[::-1][::spec.row_step]) & y.notna().to_numpy()
        if not rows.any():
            raise ValueError(f"No usable training rows before {fold.test[0].date()}")
        y_train = _training_target(y[rows]) if spec.rank_target else y[rows]
        model = spec.estimator().fit(matrix[rows].to_numpy(), y_train.to_numpy())
        test = matrix[dates.isin(fold.test)]
        out.append(pd.Series(model.predict(test.to_numpy()), index=test.index, dtype=float))
        if hasattr(model, "feature_importances_"):
            gains.append(pd.Series(model.feature_importances_, index=matrix.columns, dtype=float))
    importance = (pd.concat(gains, axis=1).mean(axis=1).sort_values(ascending=False)
                  if gains else pd.Series(dtype=float))
    return pd.concat(out).unstack("symbol"), importance, folds


def compare(signals, prices, horizon, start):
    """Rank every signal on the same month-ends and stocks.

    Returns ``(summary, by_date, results)``. ``summary`` has each signal's mean
    IC, its t-statistic and top-minus-bottom spread, and how far the first
    signal's IC is above it (``ahead``, with a paired t-statistic).
    """
    days = bt.month_ends(prices.index, start)
    panels = {k: s.reindex(index=days, columns=prices.columns) for k, s in signals.items()}
    shared = np.logical_and.reduce([p.notna().to_numpy() for p in panels.values()])
    results = {k: bt.rank_backtest(p.where(shared), prices, horizon_bars=horizon, start=start)
               for k, p in panels.items()}
    by_date = pd.DataFrame({k: r["by_date"].set_index("date")["ic"] if len(r["by_date"]) else
                            pd.Series(dtype=float) for k, r in results.items()})
    lead = by_date.iloc[:, 0]
    rows = []
    for name, r in results.items():
        gap = (lead - by_date[name]).dropna()
        spread = gap.std(ddof=1) if len(gap) > 1 else 0.0
        rows.append({"signal": name, **r["summary"], "ahead": gap.mean(),
                     "ahead_t": gap.mean() / spread * np.sqrt(len(gap)) if spread > 0 else np.nan})
    return pd.DataFrame(rows).set_index("signal"), by_date, results


def evaluate(spec, source, rivals=()):
    """Evaluate ``spec`` over a ``UniverseSource``, beside ``rivals`` (other
    specs with the same target) and the valuation-score baselines."""
    if spec.feature_set.rows != "daily" or spec.target.timeframe != "daily":
        raise ValueError("Only daily rows and daily targets can be evaluated so far")
    target = target_panel(spec.target, FeatureData(source, "daily"))
    signals, first = {}, None
    for s in (spec, *rivals):
        if s.target != spec.target:
            raise ValueError("Rivals must predict the same target")
        matrix, _ = build(None, s.feature_set, source=source)
        run = predict_walk_forward(s, matrix, target)
        first = first or run
        signals[f"{s.model} on {s.feature_set.name}"] = run[0]
    predictions, importance, folds = first
    prices = source.comparison.prices
    panels = vs.score_panels(source.comparison, bt.month_ends(prices.index, spec.first_test))
    signals |= {label: panels[key] for label, key in BASELINES.items()}
    summary, by_date, results = compare(signals, prices, spec.target.horizon, spec.first_test)
    return Evaluation(spec, predictions, summary, by_date, results[summary.index[0]]["by_bucket"],
                      importance, folds)
