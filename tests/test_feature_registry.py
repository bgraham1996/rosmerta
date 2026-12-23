"""Feature registry and specs (``features/registry.py``) and the metadata
``indicators.register`` declares for it. Pure logic: no DB, no network."""
import copy
import pickle

import numpy as np
import pandas as pd
import pytest

import indicators
from features import (
    Feature, FeatureSet, apply_transforms, feature, get_set, list_features, register_set,
)
from features import registry

LOOKAHEAD = {"days_offset_gain", "trading_days_offset_gain", "max_forward_gain",
             "max_forward_drawdown", "bars_to_target"}


@pytest.fixture(autouse=True)
def toy_registry(monkeypatch):
    """Only these features and no sets, whatever the package registers."""
    monkeypatch.setattr(registry, "_FEATURES", {})
    monkeypatch.setattr(registry, "_SETS", {})

    @feature("ret", inputs="close")
    def ret(close, days):
        return close.pct_change(days)

    @feature("excess", inputs=("close", "benchmarks"), scope="panel")
    def excess(close, benchmarks, days, benchmark="universe"):
        return close


@pytest.fixture
def ohlcv():
    n = 80
    close = pd.Series(100 + np.sin(np.arange(n) / 3) * 5 + np.arange(n) * 0.1)
    return pd.DataFrame({
        "timestamp": pd.date_range("2024-01-02 21:00", periods=n, freq="D", tz="UTC"),
        "open": close - 0.2, "high": close + 1, "low": close - 1, "close": close,
        "volume": 1000.0 + np.arange(n)})


# ------------------------------------------------------- indicator metadata
def test_exactly_the_forward_indicators_are_marked_lookahead():
    marked = {n for n in indicators._REGISTRY if indicators.indicator_info(n).lookahead}
    assert marked == LOOKAHEAD


@pytest.mark.parametrize("name", sorted(indicators._REGISTRY))
def test_declared_inputs_and_outputs_match_what_the_indicator_does(name, ohlcv):
    info = indicators.indicator_info(name)
    params = {"window": 5} if "window" in indicators.indicator_params(name) else {}
    data = ohlcv["close"] if info.inputs == "close" else ohlcv
    out = indicators._REGISTRY[name](data, **params)
    assert (tuple(out.columns) if isinstance(out, pd.DataFrame) else ()) == info.outputs


@pytest.mark.parametrize("name", sorted(indicators._REGISTRY))
def test_lookahead_flag_matches_behaviour(name, ohlcv):
    """Cut the history at bar 40: only a lookahead indicator changes its past."""
    info = indicators.indicator_info(name)
    params = {"window": 5} if "window" in indicators.indicator_params(name) else {}
    if "bars_per_day" in indicators.indicator_params(name):
        params["bars_per_day"] = 1
    data = ohlcv["close"] if info.inputs == "close" else ohlcv
    fn = indicators._REGISTRY[name]
    full, cut = (pd.DataFrame(fn(d, **params)) for d in (data, data.iloc[:41]))
    same = np.allclose(full.iloc[:41].to_numpy(float), cut.to_numpy(float), equal_nan=True)
    assert same is not info.lookahead


# ------------------------------------------------------------- registration
def test_registration_rejects_bad_declarations_and_name_clashes():
    with pytest.raises(ValueError, match="inputs"):
        feature("x", inputs="prices")
    with pytest.raises(ValueError, match="scope"):
        feature("x", scope="row")
    with pytest.raises(ValueError, match="snake_case"):
        feature("ind.x")
    with pytest.raises(ValueError, match="already registered"):
        @feature("ret")
        def other(close, days):
            return close
    assert [d.name for d in list_features()] == ["excess", "ret"]


# --------------------------------------------------------------------- keys
def test_keys_are_readable_and_include_defaults():
    assert Feature("ret", "daily", days=21).key == "ret(days=21)@daily"
    assert (Feature("excess", "weekly", days=4).key
            == "excess(benchmark='universe',days=4)@weekly")


def test_equal_calculations_are_one_feature():
    a = Feature("ret", "daily", days=21)
    assert a == Feature("ret", "daily", days=np.int64(21)) == Feature("ret", "daily", days=21.0)
    assert len({a, Feature("ret", "daily", days=21), Feature("ret", "weekly", days=21)}) == 2
    assert Feature.indicator("rsi", "daily") == Feature.indicator("rsi", "daily", window=14)


def test_bad_specs_fail_at_construction():
    with pytest.raises(ValueError, match="Unknown feature"):
        Feature("nope", "daily")
    with pytest.raises(ValueError, match="timeframe"):
        Feature("ret", "1min", days=5)
    with pytest.raises(TypeError, match="unknown parameter.*window.*missing required days"):
        Feature("ret", "daily", window=5)
    with pytest.raises(TypeError, match="family"):
        Feature("ret", "daily", days=[5, 21])
    # data arguments aren't parameters
    with pytest.raises(TypeError, match="unknown parameter.*benchmarks"):
        Feature("excess", "daily", days=5, benchmarks=None)


def test_specs_are_immutable_and_survive_copy_and_pickle():
    f = Feature("ret", "daily", days=21).rank()
    with pytest.raises(AttributeError):
        f.timeframe = "weekly"
    with pytest.raises(AttributeError):
        del f.timeframe
    f.params["days"] = 5
    assert f.params == {"days": 21}
    assert copy.deepcopy(f) == f == pickle.loads(pickle.dumps(f))


# ------------------------------------------------------------------- bridge
def test_indicator_bridge_keys_and_definition():
    f = Feature.indicator("macd", "daily", column="histogram")
    assert f.key == "ind.macd(fast=12,signal=9,slow=26)@daily:histogram"
    atr = Feature.indicator("atr", "daily", window=14).definition
    assert (atr.inputs, atr.scope) == (("ohlcv",), "series")
    assert atr.fn is indicators._REGISTRY["atr"]


@pytest.mark.parametrize("name", sorted(LOOKAHEAD))
def test_bridge_refuses_forward_indicators(name):
    with pytest.raises(ValueError, match="looks ahead"):
        Feature.indicator(name, "daily")


def test_bridge_checks_column_and_params():
    with pytest.raises(ValueError, match="column= one of macd, signal, histogram"):
        Feature.indicator("macd", "daily")
    with pytest.raises(ValueError, match="column="):
        Feature.indicator("macd", "daily", column="hist")
    with pytest.raises(ValueError, match="single column"):
        Feature.indicator("rsi", "daily", column="rsi")
    with pytest.raises(TypeError, match="missing required window"):
        Feature.indicator("sma", "daily")


# --------------------------------------------------------------- transforms
def test_transforms_change_the_key_and_leave_the_original():
    raw = Feature("ret", "daily", days=21)
    assert raw.rank().key == "rank(ret(days=21)@daily)"
    assert raw.rank().zscore().key == "zscore(rank(ret(days=21)@daily))"
    assert raw.key == raw.rank().base_key == "ret(days=21)@daily"


def test_transforms_are_cross_sectional_and_keep_nan():
    panel = pd.DataFrame({"A": [1.0, 0.1], "B": [3.0, 0.1], "C": [np.nan, 0.1]})
    ranked = apply_transforms(panel, ["rank"])
    assert ranked.iloc[0, :2].tolist() == [0.5, 1.0] and np.isnan(ranked.iloc[0, 2])
    z = apply_transforms(panel, ["zscore"])
    assert z.iloc[0, :2].tolist() == [-1.0, 1.0] and np.isnan(z.iloc[0, 2])
    assert z.iloc[1].isna().all()     # no spread: undefined, not 0 or inf


# --------------------------------------------------------------------- sets
def test_family_expands_lists_ranges_and_combinations():
    assert FeatureSet.family("ret", "daily", days=[5, 21]).keys == [
        "ret(days=5)@daily", "ret(days=21)@daily"]
    assert len(FeatureSet.family("excess", "daily", days=range(5, 20, 5),
                                 benchmark=["universe", "SPY"])) == 6
    assert FeatureSet.indicator_family("ema", "daily", window=np.arange(10, 31, 10)).keys == [
        "ind.ema(window=10)@daily", "ind.ema(window=20)@daily", "ind.ema(window=30)@daily"]


def test_composition_algebra():
    a = FeatureSet.family("ret", "daily", days=[5, 21])
    b = FeatureSet.family("ret", "daily", days=[21, 63])
    assert (a + b).keys == [f"ret(days={d})@daily" for d in (5, 21, 63)]   # no duplicate
    assert ((a + b) - b).keys == ["ret(days=5)@daily"]
    f = Feature("ret", "weekly", days=4)
    assert (a + f).keys == (a + [f]).keys and ([f] + a).keys[0] == f.key
    assert f in a + f and f.rank() not in a + f
    assert a.keys == ["ret(days=5)@daily", "ret(days=21)@daily"]           # unchanged
    with pytest.raises(TypeError):
        a + "ret"
    with pytest.raises(TypeError):
        FeatureSet.of("ret")


def test_sets_with_different_rows_do_not_combine_silently():
    a = register_set("a", FeatureSet.family("ret", "daily", days=[5]))
    b = register_set("b", FeatureSet.family("ret", "weekly", days=[4]), rows="weekly")
    with pytest.raises(ValueError, match="different rows"):
        a + b
    assert (b + Feature("ret", "daily", days=5)).rows == "weekly"


def test_fingerprint_ignores_order_and_tracks_versions(monkeypatch):
    a = FeatureSet.family("ret", "daily", days=[5, 21])
    before = a.fingerprint
    assert before == FeatureSet.family("ret", "daily", days=[21, 5]).fingerprint
    assert before != FeatureSet.family("ret", "daily", days=[5]).fingerprint

    ranked = FeatureSet.of(*(f.rank() for f in a))
    ranked_before = ranked.fingerprint
    monkeypatch.setitem(registry.TRANSFORMS, "rank", (registry._rank, 2))
    assert ranked.fingerprint != ranked_before and a.fingerprint == before

    old = registry._FEATURES["ret"]
    registry._FEATURES["ret"] = registry.FeatureDef("ret", old.fn, old.inputs, old.scope, 2)
    assert a.fingerprint != before


def test_register_set_defaults_lookup_and_clash():
    a = FeatureSet.family("ret", "daily", days=[5, 21])
    v1 = register_set("v1", a)
    assert (v1.rows, v1.universe, v1.name) == ("daily", "core+holdings", "v1")
    assert get_set("v1") is v1
    register_set("v1", a)                                  # same contents: a reload
    with pytest.raises(ValueError, match="already registered"):
        register_set("v1", a - Feature("ret", "daily", days=5))
    with pytest.raises(ValueError, match="empty"):
        register_set("none", a - a)
    with pytest.raises(ValueError, match="Registered: v1"):
        get_set("v2")
    with pytest.raises(ValueError, match="rows"):
        register_set("h", a, rows="hourly")
