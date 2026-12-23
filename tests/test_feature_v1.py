"""The v1 features against the snapshot models they come from, at several dates,
so the two can't drift apart. DB-free (``feature_sources.long_source``)."""
import numpy as np
import pandas as pd
import pytest

import indicators
from features import Feature, FeatureData, FeatureSet, build, compute, get_set
from feature_sources import SYMBOLS, long_source
from price_models import fundamental_metrics as fm
from price_models import market_comparison as mc
from price_models import price_ranges as pr
from price_models import price_stats as ps

# Fridays, so weekly features have just completed a bar
DATES = [pd.Timestamp(d) for d in ("2022-11-18", "2023-03-17", "2023-06-09")]


@pytest.fixture(scope="module")
def source():
    return long_source()


@pytest.fixture(scope="module")
def v1(source):
    return build(None, "v1", source=source)[0]


def assert_matches(v1, key, date, expected, **kw):
    got = v1[key].xs(date, level="date")
    expected = pd.Series(expected, dtype=float).reindex(got.index)
    assert expected.notna().any()
    np.testing.assert_allclose(got, expected, rtol=1e-9, atol=1e-12, err_msg=key, **kw)


def test_v1_is_the_agreed_set_and_every_feature_has_values(v1):
    s = get_set("v1")
    assert (len(s), s.rows, s.universe) == (41, "daily", "core+holdings")
    empty = [k for k in v1 if v1[k].notna().sum() == 0]
    assert not empty


@pytest.mark.parametrize("date", DATES)
def test_price_features_match_stock_stats(v1, source, date):
    stats = ps.stats_table(source.comparison.prices, date).set_index("symbol")
    for key, col in {"vol(bars=21)": "vol_1m", "vol(bars=63)": "vol_3m",
                     "vol_pct_5y()": "vol_3m_percentile",
                     "pct_from_52w_high()": "pct_from_52w_high",
                     "range_position_52w()": "range_position_52w"}.items():
        assert_matches(v1, f"{key}@daily", date, stats[col])


@pytest.mark.parametrize("date", DATES)
def test_stretch_matches_price_ranges(v1, source, date):
    for n in (50, 200):
        want = {s: pr.stretch(p.loc[:date], n).get(date) for s, p in source.comparison.prices.items()}
        assert_matches(v1, f"stretch(bars={n})@daily", date, want)


@pytest.mark.parametrize("date", DATES)
def test_excess_return_matches_relative_metrics(source, date):
    """The snapshot uses calendar windows, so count the bars in each one."""
    prices = source.comparison.prices
    rel = mc.relative_metrics(source.comparison, "universe", as_of=date).set_index("symbol")
    for window in ("1m", "3m", "1y"):
        start = date - mc.WINDOWS[window]
        bars = int(((prices.index > start) & (prices.index <= date)).sum())
        got = compute(Feature("excess_ret", "daily", bars=bars), FeatureData(source, "daily")).loc[date]
        want = rel[f"excess_{window}"].reindex(got.index)
        both = got.notna() & want.notna()
        assert both.sum() >= 6
        np.testing.assert_allclose(got[both], want[both], rtol=1e-9)


@pytest.mark.parametrize("date", DATES)
def test_beta_and_correlation_match_the_weekly_model(v1, source, date):
    returns = mc.daily_returns(source.comparison.prices)
    spy = mc.daily_returns(source.comparison.benchmark_prices)["SPY"]
    want_beta, want_corr = {}, {}
    for s in SYMBOLS[:-1]:
        # The model compounds daily returns, so it has a stub first week that
        # a week-on-week return can't have: start from the first full week.
        d = mc.aligned_returns(returns[s], spy).loc["2021-01-11":date]
        w = mc.weekly_returns(d)
        want_beta[s] = mc.rolling_beta(d["stock"], d["bench"]).iloc[-1]
        want_corr[s] = w["stock"].iloc[-104:].corr(w["bench"].iloc[-104:])
    assert_matches(v1, "beta(bars=104,benchmark='SPY')@weekly", date, want_beta)
    assert_matches(v1, "corr(bars=104,benchmark='SPY')@weekly", date, want_corr)


@pytest.mark.parametrize("date", DATES)
def test_value_features_match_multiples_snapshot(v1, source, date):
    snap = mc.multiples_snapshot(source.comparison, date).set_index("symbol")
    real = snap["peer_level"] != "universe"
    assert not real["LONE"]
    for m in ("pe", "ps", "pfcf"):
        assert_matches(v1, f"{m}()@daily", date, snap[m])
        assert_matches(v1, f"{m}_vs_own_5y()@daily", date, snap[f"{m}_vs_history"])
        assert_matches(v1, f"{m}_vs_peers()@daily", date, snap[f"{m}_vs_peers"].where(real))
    y = snap["fcf_yield"]
    assert_matches(v1, "fcf_yield()@daily", date, y)
    assert_matches(v1, "fcf_yield_vs_own_5y()@daily", date, y - snap["fcf_yield_5y_median"])
    assert_matches(v1, "fcf_yield_vs_peers()@daily", date,
                   (y - snap["fcf_yield_peer_median"]).where(real))


@pytest.mark.parametrize("date", DATES)
def test_quality_features_match_metrics_snapshot(v1, source, date):
    snap = fm.metrics_snapshot(source.comparison, date).set_index("symbol")
    for m in ("gross_margin", "operating_margin", "fcf_margin", "roe", "revenue_growth",
              "net_debt_to_op_income"):
        assert_matches(v1, f"{m}()@daily", date, snap[m])


def test_a_figure_the_newest_filing_lacks_is_missing_not_older(v1):
    p1 = v1.xs("P1", level="symbol")
    recent = p1.loc["2023-06-01":]
    assert recent["gross_margin()@daily"].isna().all()
    assert recent["operating_margin()@daily"].notna().all()


def test_atr_and_macd_are_scaled_by_price(v1, source):
    d, day = FeatureData(source, "daily"), DATES[0]
    bars = d.input("ohlcv", "P2")
    assert v1.at[(day, "P2"), "atr_pct(window=14)@daily"] == pytest.approx(
        indicators.atr(bars)[day] / bars["close"][day])
    assert v1.at[(day, "P2"), "macd_hist_pct(fast=12,signal=9,slow=26)@daily"] == pytest.approx(
        indicators.macd(bars["close"])["histogram"][day] / bars["close"][day])


def test_a_missing_day_does_not_lose_its_move_from_excess_return():
    close = pd.DataFrame({"A": [100.0, np.nan, 110.0], "B": [50.0, 50.0, 50.0], "C": [9.0, 9.0, 9.0]},
                         index=pd.bdate_range("2024-01-01", periods=3))
    from features.relative import excess_ret
    out = excess_ret(close, bars=1)
    assert out["A"].iloc[2] == pytest.approx(0.10) and np.isnan(out["A"].iloc[1])


def test_features_refuse_timeframes_their_maths_does_not_fit():
    with pytest.raises(ValueError, match="only works on: daily"):
        Feature("vol", "weekly", bars=21)
    with pytest.raises(ValueError, match="only works on: weekly"):
        Feature("beta", "daily")
    assert FeatureSet.family("ret", "weekly", bars=[4]).keys == ["ret(bars=4)@weekly"]
