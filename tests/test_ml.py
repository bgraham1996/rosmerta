"""Targets (``features/targets.py``) and the walk-forward evaluator (``ml/``).
Synthetic prices; no DB, no network."""
import numpy as np
import pandas as pd
import pytest

from features import Feature, FeatureData, FeatureSet, Target, get_set, list_targets, target_panel
from features.targets import target
from feature_sources import long_source
from ml import ModelSpec, evaluate, predict_latest, walk_forward
from ml.evaluate import base_rates, compare, compare_probabilities, predict_walk_forward

DAYS = pd.bdate_range("2023-01-02", periods=60)
RET, DROP = Target("fwd_excess_ret", "daily", bars=5), Target("drop_hit", "daily", bars=5, threshold=0.08)


def panels(seed=1, days=DAYS, n=4):
    rng = np.random.default_rng(seed)
    close = pd.DataFrame(50 * np.exp(np.cumsum(rng.normal(0, 0.03, (len(days), n)), axis=0)),
                         index=days, columns=list("ABCDEFGH")[:n])
    return {"open": close, "high": close * 1.01, "low": close * 0.99, "close": close,
            "volume": close * 0 + 1e6}


def compute(spec, ohlcv):
    return spec.definition.fn(ohlcv, **spec.params)


# --------------------------------------------------------------------- targets
def test_return_target_by_hand():
    close = pd.DataFrame({"A": [100.0, 110.0, 121.0], "B": [100.0, 100.0, 100.0]}, index=DAYS[:3])
    out = compute(Target("fwd_excess_ret", "daily", bars=1), {"close": close})
    assert out["A"].tolist()[:2] == pytest.approx([0.05, 0.05])     # +10% less the 5% average
    assert out.iloc[-1].isna().all()


def test_drop_target_starts_the_day_after_entry_and_counts_a_touch():
    close = pd.DataFrame({"A": [100.0] * 5}, index=DAYS[:5])
    low = pd.DataFrame({"A": [50.0, 99.0, 92.0, 99.0, 99.0]}, index=DAYS[:5])
    out = compute(Target("drop_hit", "daily", bars=2, threshold=0.08), {"close": close, "low": low})
    # Entry day's own low is past; a touch of exactly 8% counts; two bars must remain.
    assert out["A"].tolist()[:3] == [1.0, 1.0, 0.0]
    assert out["A"].isna().tolist() == [False, False, False, True, True]


@pytest.mark.parametrize("spec", [RET, DROP], ids=lambda s: s.name)
def test_targets_read_only_the_next_bars(spec):
    t, base = 30, panels()
    want = compute(spec, base).iloc[t]
    assert want.notna().all()
    for change in (slice(0, t), slice(t + spec.horizon + 1, None)):
        ohlcv = {k: p.copy() for k, p in base.items()}
        for p in ohlcv.values():
            p.iloc[change] *= 3.0
        pd.testing.assert_series_equal(compute(spec, ohlcv).iloc[t], want)
    assert compute(spec, base).iloc[-spec.horizon:].isna().all().all()


def test_targets_use_each_stocks_own_bars():
    ohlcv = panels()
    for p in ohlcv.values():
        p.iloc[32, 0] = np.nan                  # A misses a day inside the window
    own = ohlcv["close"]["A"].dropna()
    raw = own.shift(-5) / own - 1
    out = compute(RET, ohlcv)
    b = ohlcv["close"]["B"]
    assert (out["A"] - out["B"]).iloc[30] == pytest.approx(
        raw[DAYS[30]] - (b.iloc[35] / b.iloc[30] - 1))
    assert np.isnan(out["A"].iloc[32])


def test_target_specs():
    assert RET.key == "fwd_excess_ret(bars=5)@daily" and RET.horizon == 5
    assert Target("fwd_excess_ret", "daily") == Target("fwd_excess_ret", "daily", bars=21.0)
    assert [(d.name, d.kind, d.direction) for d in list_targets()] == [
        ("drop_hit", "binary", "down"), ("fwd_excess_ret", "regression", "up")]
    with pytest.raises(TypeError):
        FeatureSet.of(RET)                      # a target can't be an input
    for bad in (0, -5, 1.5, True):
        with pytest.raises((ValueError, TypeError)):
            Target("fwd_excess_ret", "daily", bars=bad)
    with pytest.raises(TypeError):
        Target("fwd_excess_ret", "daily", days=21)
    with pytest.raises(ValueError, match="bars"):
        target("no_horizon", kind="regression", direction="up")(lambda ohlcv: ohlcv)


# ---------------------------------------------------------------- walk-forward
def test_no_training_window_reaches_the_test_block():
    days = pd.bdate_range("2020-01-01", "2023-08-31")
    folds = walk_forward(days, horizon=21, first_test="2022-01-01", test_months=6)
    assert len(folds) == 4
    for f in folds:
        at = days.get_loc(f.test[0])
        assert days.get_loc(f.train[-1]) + 21 + 5 < at
        assert f.train[0] == days[0]
    tested = folds[0].test.append([f.test for f in folds[1:]])
    assert tested.equals(days[days >= "2022-01-01"])        # every day once
    with pytest.raises(ValueError, match="No training data"):
        walk_forward(days, 21, "2020-01-10")


# ------------------------------------------------------------------ evaluation
FEATURES = FeatureSet.of(Feature("ret", "daily", bars=5), Feature("ret", "daily", bars=21))


def spec(**kw):
    s = FeatureSet(FEATURES.features, rows="daily", universe="core+holdings", name="toy")
    return ModelSpec(s, RET, first_test="2022-01-03", **kw)


def toy(signal, n=30, seed=3):
    """A matrix whose first column predicts the target with weight ``signal``."""
    days = pd.bdate_range("2020-01-01", periods=800)
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(len(days), n))
    names = [f"S{i:02d}" for i in range(n)]
    y = pd.DataFrame(signal * x + rng.normal(size=x.shape), index=days, columns=names)
    y.iloc[-5:] = np.nan
    index = pd.MultiIndex.from_product([days, names], names=["date", "symbol"])
    matrix = pd.DataFrame({"x": x.ravel(), "noise": rng.normal(size=x.size)}, index=index)
    return matrix, y


def daily_ic(predictions, y):
    a, b = predictions.rank(axis=1), y.reindex(predictions.index).rank(axis=1)
    return a.corrwith(b, axis=1).mean()


@pytest.mark.parametrize("model", ["xgb", "ridge"])
def test_finds_a_planted_signal_and_nothing_in_noise(model):
    matrix, y = toy(0.5)
    predictions, importance, _ = predict_walk_forward(spec(model=model), matrix, y)
    assert predictions.index[0] == pd.Timestamp("2022-01-03")
    assert daily_ic(predictions, y) > 0.3
    if model == "xgb":
        assert importance.index[0] == "x"
    matrix, y = toy(0.0)
    assert abs(daily_ic(predict_walk_forward(spec(model=model), matrix, y)[0], y)) < 0.03


def test_a_fold_ignores_targets_that_ended_after_it_starts():
    matrix, y = toy(0.5)
    before, _, folds = predict_walk_forward(spec(model="ridge"), matrix, y)
    changed = y.copy()
    changed[changed.index > folds[0].train[-1]] *= -50
    after = predict_walk_forward(spec(model="ridge"), matrix, changed)[0]
    first = folds[0].test
    pd.testing.assert_frame_equal(before.loc[first], after.loc[first])
    assert not np.allclose(before.loc[folds[-1].test], after.loc[folds[-1].test])


def test_compare_uses_the_same_stocks_for_every_signal():
    days = pd.bdate_range("2022-01-03", periods=260)
    prices = panels(days=days, n=8)["close"]
    prices = pd.concat([prices.add_suffix(str(i)) * (1 + i) for i in range(4)], axis=1)
    prices *= np.exp(np.cumsum(np.random.default_rng(5).normal(0, 0.02, prices.shape), axis=0))
    perfect = prices.shift(-21) / prices - 1
    thin = -perfect
    thin.iloc[:, :6] = np.nan
    summary, by_date, results = compare({"good": perfect, "bad": thin}, prices, 21, "2022-01-01")
    assert summary.loc["good", "mean_ic"] == pytest.approx(1)
    assert summary.loc["bad", "mean_ic"] == pytest.approx(-1)
    assert summary.loc["bad", "ahead"] == pytest.approx(2) and summary.loc["good", "ahead"] == 0
    assert all((r["by_date"]["n"] == 26).all() for r in results.values())


def test_spec_id_and_refusals():
    assert spec().id == spec().id == spec(params={"max_depth": 3}).id
    assert len({spec().id, spec(model="ridge").id, spec(params={"max_depth": 4}).id,
                spec(row_step=1).id, spec(rank_target=False).id}) == 5
    with pytest.raises(ValueError, match="binary target choose from xgb, logistic"):
        ModelSpec(FEATURES, DROP, model="ridge")
    assert ModelSpec(FEATURES, DROP).rank_target is False
    with pytest.raises(ValueError, match="Unknown model"):
        spec(model="nope")
    assert ModelSpec("v1-ranked", RET).feature_set is get_set("v1-ranked")


def test_evaluate_end_to_end(monkeypatch):
    from price_models import backtest as bt
    monkeypatch.setattr(bt.rank_backtest, "__defaults__",
                        (21, 5, None, None, 5, "signal"))       # seven stocks, not 97
    result = evaluate(spec(params={"n_estimators": 20}), long_source(), rivals=[spec(model="ridge")])
    assert list(result.summary.index) == ["xgb on toy", "ridge on toy", "valuation score",
                                          "momentum pillar"]
    assert result.summary["dates"].nunique() == 1 and result.summary["dates"].iloc[0] > 5
    assert set(result.importance.index) == set(FEATURES.keys)


def test_target_panel_checks_the_timeframe():
    with pytest.raises(ValueError, match="daily"):
        target_panel(RET, FeatureData(long_source(120), "weekly"))


@pytest.mark.parametrize("which, shown", [("return", ["xgb on v1-ranked", "momentum pillar"]),
                                          ("drop", ["xgb on v1", "logistic on vol-only", "base rate"])])
def test_cli_evaluate_is_read_only(monkeypatch, which, shown):
    import sys
    import main
    from click.testing import CliRunner
    from price_models import backtest as bt
    from rich.console import Console
    from test_cli_features import ReadOnlyConn
    conn = ReadOnlyConn()

    def load(c, universe):
        assert c.readonly and universe == "core+holdings"
        return long_source()
    monkeypatch.setattr("psycopg2.connect", lambda **kw: conn)
    monkeypatch.setattr(sys.modules["features"], "load_source", load)
    monkeypatch.setattr(bt.rank_backtest, "__defaults__", (21, 5, None, None, 5, "signal"))
    monkeypatch.setattr(compare_probabilities, "__defaults__", (5,))
    monkeypatch.setattr(main, "console", Console(width=200))
    out = CliRunner().invoke(main.cli, ["--no-log-file", "model", "evaluate", "--top", "3",
                                      "--target", which])
    assert out.exit_code == 0, out.output
    assert all(text in out.output for text in shown)
    assert conn.closed


def test_cli_threshold_needs_the_drop_target():
    import main
    from click.testing import CliRunner
    out = CliRunner().invoke(main.cli, ["--no-log-file", "model", "evaluate", "--threshold", "0.1"])
    assert out.exit_code == 2 and "--target drop" in out.output


# ----------------------------------------------------------- yes/no targets
@pytest.mark.parametrize("model", ["xgb", "logistic"])
def test_probabilities_are_calibrated_and_out_of_sample(model):
    matrix, noise = toy(0.0)
    x = matrix["x"].unstack()
    p = 1 / (1 + np.exp(1 - 1.5 * x))
    y = (pd.DataFrame(np.random.default_rng(9).uniform(size=p.shape), p.index, p.columns) < p)
    y = y.astype(float).where(noise.notna())
    drop = ModelSpec(spec().feature_set, DROP, model=model, first_test="2022-01-03")
    predictions, _, folds = predict_walk_forward(drop, matrix, y)
    assert predictions.min().min() > 0 and predictions.max().max() < 1
    summary, _, table = compare_probabilities(
        {model: predictions, "truth": p, "base rate": base_rates(y, folds)}, y, "2022-01-01")
    assert summary.loc[model, "auc"] == pytest.approx(summary.loc["truth", "auc"], abs=0.03)
    assert summary.loc[model, "skill"] > 0.1 and summary.loc["base rate", "skill"] == 0
    assert summary.loc["base rate", "auc"] == 0.5
    assert (table["forecast"] - table["happened"]).abs().max() < 0.12


def test_compare_probabilities_by_hand():
    days = pd.DatetimeIndex(["2022-01-31", "2022-02-28", "2022-03-31"])
    y = pd.DataFrame([[1, 0, 0, 1], [0, 0, 1, np.nan], [0, 0, 0, 0]], days, list("ABCD"), dtype=float)
    good = pd.DataFrame([[.9, .1, .2, .8], [.1, .2, .7, .5], [.1] * 4], days, list("ABCD"))
    flat = good * 0 + 0.5
    summary, by_date, table = compare_probabilities({"good": good, "flat": flat}, y, "2022-01-01",
                                                    min_stocks=3)
    assert list(by_date.index) == list(days[:2])            # nothing dropped in March
    assert summary["n"].tolist() == [7, 7]                  # D has no outcome in February
    assert summary["auc"].tolist() == [1.0, 0.5]
    assert summary.loc["good", "brier"] == pytest.approx((.01 + .01 + .04 + .04 + .01 + .04 + .09) / 7)
    assert summary.loc["flat", "brier"] == 0.25 and table["n"].sum() == 7


def test_base_rate_uses_only_training_days():
    matrix, y = toy(0.0)
    y = (y > 0).astype(float).where(y.notna())
    _, _, folds = predict_walk_forward(spec(model="ridge"), matrix, y)
    late = y.copy()
    late[late.index > folds[0].train[-1]] = 1.0
    first = folds[0].test
    pd.testing.assert_frame_equal(base_rates(y, folds).loc[first], base_rates(late, folds).loc[first])


# ----------------------------------------------------------- today's drop odds
VOL_DROP = ModelSpec("vol-only", Target("drop_hit", "daily", threshold=0.05), model="logistic")


def uneven_source(monkeypatch):
    """``long_source`` with volatility that differs by stock and lasts."""
    source = long_source()
    scale = dict(zip(source.comparison.prices.columns, (3.0, 0.5, 0.6, 1.0, 1.5, 2.0, 2.5)))
    bars = source.daily
    wild = {f: (p / p.bfill().iloc[0]) ** pd.Series(scale) * 50 for f, p in bars.items() if f != "volume"}
    monkeypatch.setitem(source.__dict__, "daily", {**wild, "volume": bars["volume"]})
    monkeypatch.setitem(source.comparison.__dict__, "prices", wild["close"])
    return source


def test_predict_latest_by_stock(monkeypatch):
    source = uneven_source(monkeypatch)
    out = predict_latest(VOL_DROP, source)
    assert (out["date"] == source.end).all() and out["prediction"].between(0, 1).all()
    vol = source.comparison.prices.pct_change().iloc[-63:].std()
    assert out["prediction"].rank().corr(vol.rank()) > 0.95       # more volatile, more likely
    happened = target_panel(VOL_DROP.target, FeatureData(source, "daily"))
    assert out.loc["P1", "own_rate"] == pytest.approx(happened["P1"].mean())
    assert out["percentile"].max() == 1.0


def test_a_new_listing_gets_no_estimate():
    out = predict_latest(VOL_DROP, long_source(460))              # NEW has about 25 bars
    assert np.isnan(out.loc["NEW", "prediction"]) and out.loc["P1", "prediction"] > 0


@pytest.fixture
def drops(monkeypatch):
    import sys
    import main
    from click.testing import CliRunner
    from rich.console import Console
    from test_cli_features import ReadOnlyConn
    conn = ReadOnlyConn()

    class Book:
        held = ["P2", "P5"]

        def __init__(self, c):
            assert c.readonly

        def get_holdings(self):
            return pd.DataFrame({"symbol": self.held})
    monkeypatch.setattr("psycopg2.connect", lambda **kw: conn)
    monkeypatch.setattr("data_models.portfolio.Portfolio", Book)
    monkeypatch.setattr(sys.modules["features"], "load_source", lambda c, u: long_source())

    def run(*args):
        monkeypatch.setattr(main, "console", Console(width=200))
        out = CliRunner().invoke(main.cli, ["--no-log-file", "model", "drops", *args])
        assert conn.closed
        return out
    run.book = Book
    return run


def test_cli_drops_shows_the_open_book(drops):
    out = drops("--threshold", "0.055", "--bars", "10")
    assert out.exit_code == 0, out.output
    assert "Chance of a drop of 5.5% or more within 10 trading days" in out.output
    assert "P2" in out.output and "P5" in out.output and "P1" not in out.output


def test_cli_drops_other_stocks_and_empty_book(drops):
    out = drops("--symbol", "p1", "--symbol", "ZZZ")
    assert out.exit_code == 0 and "P1" in out.output and "ZZZ: not in core or holdings" in out.output
    drops.book.held = []
    out = drops()
    assert out.exit_code == 1 and "No open holdings" in out.output
