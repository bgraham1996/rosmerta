"""Walk-forward evaluation of a ``ModelSpec`` against simple baselines.

Every prediction comes from a model that saw only data whose forward window had
ended before that test block. The model and the baselines are then judged on the
same month-ends and the same stocks: a return target by rank correlation
(``price_models.backtest``), a yes/no target by AUC, Brier score and calibration.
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
    by_date: pd.DataFrame           # month-end × signal: rank IC, or AUC if binary
    by_bucket: pd.DataFrame         # the model's quintiles, or calibration if binary
    importance: pd.Series           # mean share per feature over folds (xgb only)
    folds: list


def _training_target(y):
    return y.groupby(level="date").rank(pct=True) - 0.5


def _predict(model, x, kind):
    return model.predict_proba(x)[:, 1] if kind == "binary" else model.predict(x)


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
        out.append(pd.Series(_predict(model, test.to_numpy(), spec.kind), index=test.index,
                             dtype=float))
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
    rows = []
    for name, r in results.items():
        ahead, t = _paired(by_date.iloc[:, 0] - by_date[name])
        rows.append({"signal": name, **r["summary"], "ahead": ahead, "ahead_t": t})
    return pd.DataFrame(rows).set_index("signal"), by_date, results


def base_rates(target, folds):
    """How often it happened up to each fold, as every stock's probability: the
    forecast of someone who knows the history but not the stocks."""
    return pd.concat([pd.DataFrame(np.nanmean(target.loc[f.train].to_numpy()), index=f.test,
                                   columns=target.columns) for f in folds])


def calibration(probability, happened, bands=5):
    """Equal-sized bands of forecast probability beside how often it happened."""
    band = pd.qcut(probability.rank(method="first"), bands, labels=False) + 1
    return (pd.DataFrame({"band": band, "forecast": probability, "happened": happened})
            .groupby("band").agg(n=("happened", "size"), lowest=("forecast", "min"),
                                 highest=("forecast", "max"), forecast=("forecast", "mean"),
                                 happened=("happened", "mean")).reset_index())


def _paired(gap):
    gap = gap.dropna()
    spread = gap.std(ddof=1) if len(gap) > 1 else 0.0
    return gap.mean(), gap.mean() / spread * np.sqrt(len(gap)) if spread > 0 else np.nan


def compare_probabilities(signals, target, start, min_stocks=bt.MIN_STOCKS_PER_DATE):
    """Judge probability forecasts on the same month-ends and stocks.

    Returns ``(summary, by_date, calibration of the first signal)``:

    - ``auc``: the mean over dates of the chance that a stock that dropped was
      given a higher probability than one that didn't (0.5 is no skill). Within a
      date, so knowing when the whole market is risky doesn't count.
    - ``brier``: mean squared error of the probabilities. ``skill`` is how much
      lower that is than the last signal's (the base rate); this one does reward
      knowing when.
    - ``ahead`` / ``ahead_t``: the first signal's AUC lead over each, paired by
      date; ``brier_ahead_t`` the same for its Brier score.
    """
    from sklearn.metrics import roc_auc_score
    days = bt.month_ends(target.index, start)
    y = target.reindex(days)
    panels = {k: p.reindex(index=days, columns=y.columns) for k, p in signals.items()}
    shared = y.notna() & np.logical_and.reduce([p.notna().to_numpy() for p in panels.values()])
    # A date where every stock or none dropped can't rank anything
    ok = (shared.sum(axis=1) >= min_stocks) & (y.where(shared).nunique(axis=1) == 2)
    y, shared = y[ok], shared[ok]
    if y.empty:
        raise ValueError("No month-end has enough stocks with every signal")
    truth = y.where(shared)
    auc = pd.DataFrame({k: [roc_auc_score(truth.loc[d].dropna(), p.loc[d][shared.loc[d]])
                            for d in y.index] for k, p in panels.items()}, index=y.index)
    error = {k: (p[ok].where(shared) - truth) ** 2 for k, p in panels.items()}
    brier_by_date = pd.DataFrame({k: e.mean(axis=1) for k, e in error.items()})
    brier = {k: float(np.nanmean(e.to_numpy())) for k, e in error.items()}
    names = list(panels)
    rows = []
    for k in names:
        ahead, t = _paired(auc[names[0]] - auc[k])
        rows.append({"signal": k, "dates": len(y), "n": int(shared.to_numpy().sum()),
                     "first_date": y.index[0], "last_date": y.index[-1],
                     "auc": auc[k].mean(), "brier": brier[k],
                     "skill": 1.0 - brier[k] / brier[names[-1]], "ahead": ahead, "ahead_t": t,
                     "brier_ahead_t": _paired(brier_by_date[k] - brier_by_date[names[0]])[1]})
    first = panels[names[0]][ok].where(shared).stack().dropna()
    table = calibration(first, truth.stack().reindex(first.index))
    return pd.DataFrame(rows).set_index("signal"), auc, table


def evaluate(spec, source, rivals=()):
    """Evaluate ``spec`` over a ``UniverseSource``, beside ``rivals`` (other
    specs with the same target) and simple baselines: the valuation score for a
    return target, the base rate for a yes/no one."""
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
        signals[s.label] = run[0]
    predictions, importance, folds = first
    if spec.kind == "binary":
        signals["base rate"] = base_rates(target, folds)
        summary, by_date, table = compare_probabilities(signals, target, spec.first_test)
        return Evaluation(spec, predictions, summary, by_date, table, importance, folds)
    prices = source.comparison.prices
    panels = vs.score_panels(source.comparison, bt.month_ends(prices.index, spec.first_test))
    signals |= {label: panels[key] for label, key in BASELINES.items()}
    summary, by_date, results = compare(signals, prices, spec.target.horizon, spec.first_test)
    return Evaluation(spec, predictions, summary, by_date, results[summary.index[0]]["by_bucket"],
                      importance, folds)
